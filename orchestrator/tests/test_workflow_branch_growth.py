"""The architect revalidation pass re-declares a plan against its branch's own work (task 5732).

Both triggers run the same pass: a requeue revalidation in PLAN, and a growth
revalidation at an EXECUTE iteration head once the task's own work carries
``plan_growth_revalidation_commits`` more commits than an architect last
reviewed. Every row runs on the amendment-delivery scene: real git, a real
EventStore and a real BriefingAssembler, so the briefs asserted on are built
from real branch data.
"""
from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest
from _amendment_delivery_scene import PLAN_FILE, AmendmentScene, Step, confirm

from orchestrator.agents.revalidation_briefing import BRANCH_TOUCHED_HEADING
from orchestrator.branch_growth import BRANCH_GROWTH_KEY
from orchestrator.event_store import EventType
from orchestrator.workflow import WorkflowOutcome

pytestmark = [pytest.mark.asyncio, pytest.mark.usefixtures('code_default_config'), pytest.mark.medium]

_TEXT = 'Greet the caller by name.'
_STEPS = (Step('step-1', 'test'), Step('step-2', 'impl'))
UNDECLARED = 'extra/undeclared.py'
SECOND = 'extra/second.py'


def _touched_section(prompt: str) -> str:
    assert BRANCH_TOUCHED_HEADING in prompt, 'the brief carries no branch-touched section'
    return prompt.split(BRANCH_TOUCHED_HEADING, 1)[1].split('\n## ', 1)[0]


def _own_work(scene: AmendmentScene) -> None:
    """Two own commits, both outside the plan's files."""
    scene.commit({UNDECLARED: 'x = 1\n'}, 'own work outside the plan')
    scene.commit({SECOND: 'y = 1\n'}, 'more own work outside the plan')


def _main_overlaps_the_plan(scene: AmendmentScene) -> None:
    scene.advance_main({PLAN_FILE: 'def greet(name):\n    return name.title()\n'})


class TestRequeueTrigger:
    async def test_the_brief_lists_the_branch_touched_set_and_the_event_names_the_trigger(
        self, tmp_path: Path,
    ) -> None:
        scene = AmendmentScene(tmp_path)
        await scene.seed_plan(_TEXT, _STEPS)
        _own_work(scene)
        _main_overlaps_the_plan(scene)

        revalidation = await scene.dispatch(_TEXT, architect=[confirm()])

        assert revalidation.outcome is WorkflowOutcome.PLANNED
        [prompt] = revalidation.prompts
        section = _touched_section(prompt)
        assert f'`{UNDECLARED}`' in section and f'`{SECOND}`' in section
        assert [event['trigger'] for event in scene.events(EventType.plan_revalidated)] == ['requeue']

    async def test_the_pass_re_baselines_the_reviewed_count(self, tmp_path: Path) -> None:
        scene = AmendmentScene(tmp_path)
        await scene.seed_plan(_TEXT, _STEPS)
        _own_work(scene)
        _main_overlaps_the_plan(scene)

        await scene.dispatch(_TEXT, architect=[confirm()])

        assert scene.plan()[BRANCH_GROWTH_KEY] == {'reviewed_at_commits': 2, 'remaining': 1}

    async def test_a_branch_with_no_own_commits_writes_no_record(self, tmp_path: Path) -> None:
        scene = AmendmentScene(tmp_path)
        await scene.seed_plan(_TEXT, _STEPS)
        _main_overlaps_the_plan(scene)

        revalidation = await scene.dispatch(_TEXT, architect=[confirm()])

        assert revalidation.outcome is WorkflowOutcome.PLANNED
        assert BRANCH_GROWTH_KEY not in scene.plan()

    async def test_a_stacked_predecessor_is_neither_counted_nor_listed(self, tmp_path: Path) -> None:
        scene = AmendmentScene(tmp_path)
        await scene.stack_on_predecessor(commits=3)
        await scene.seed_plan(_TEXT, _STEPS)
        _own_work(scene)
        _main_overlaps_the_plan(scene)

        revalidation = await scene.dispatch(_TEXT, architect=[confirm()])

        assert revalidation.outcome is WorkflowOutcome.PLANNED
        assert scene.plan()[BRANCH_GROWTH_KEY]['reviewed_at_commits'] == 2
        [prompt] = revalidation.prompts
        section = _touched_section(prompt)
        assert f'`{UNDECLARED}`' in section
        assert 'pred/' not in section

    async def test_an_unreadable_touched_set_is_rendered_and_plan_still_proceeds(
        self, tmp_path: Path,
    ) -> None:
        scene = AmendmentScene(tmp_path)
        await scene.seed_plan(_TEXT, _STEPS)
        _own_work(scene)
        _main_overlaps_the_plan(scene)
        unreadable = AsyncMock(return_value=([], RuntimeError('boom')))

        with patch.object(scene.git_ops, 'get_files_touched_in_branch', unreadable):
            revalidation = await scene.dispatch(_TEXT, architect=[confirm()])

        assert revalidation.outcome is WorkflowOutcome.PLANNED
        [prompt] = revalidation.prompts
        section = _touched_section(prompt)
        assert 'boom' in section
        assert f'`{UNDECLARED}`' not in section
