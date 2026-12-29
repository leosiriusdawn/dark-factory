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
from _amendment_delivery_scene import (
    PLAN_FILE,
    Action,
    AmendmentScene,
    Step,
    add_step,
    confirm,
    deny_lock_grants,
    lose_plan,
    mark,
    report_already_done,
    request_growth_revalidation,
    widen,
)

from orchestrator.agents.revalidation_briefing import BRANCH_TOUCHED_HEADING, revalidation_reason
from orchestrator.branch_growth import BRANCH_GROWTH_KEY, GrowthFiring
from orchestrator.event_store import EventType
from orchestrator.workflow import WorkflowOutcome, WorkflowState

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


_THRESHOLD = 3
_IMPLEMENTER_PASS: list[Action] = []
_WIDENING_PASS = [widen(UNDECLARED), confirm()]


def _grow(scene: AmendmentScene, commits: int, *, start: int = 0) -> None:
    """*commits* own commits; the first of them writes the undeclared file."""
    for i in range(start, start + commits):
        path = UNDECLARED if i == 0 else f'greeter/grown_{i}.py'
        scene.commit({path: f'g = {i}\n'}, f'own commit {i}')


async def _grown_scene(tmp_path: Path, **config: object) -> AmendmentScene:
    """A seeded plan, then three own commits, one outside the plan's files."""
    scene = AmendmentScene(tmp_path, **{'plan_growth_revalidation_commits': _THRESHOLD, **config})
    await scene.seed_plan(_TEXT, _STEPS)
    _grow(scene, _THRESHOLD)
    return scene


class TestGrowthTrigger:
    async def test_the_growth_pass_fires_once_briefed_as_growth(self, tmp_path: Path) -> None:
        scene = await _grown_scene(tmp_path)

        execution = await scene.execute_passes(_TEXT, passes=[_WIDENING_PASS, _IMPLEMENTER_PASS])

        assert execution.roles == ['architect', 'implementer']
        firing = GrowthFiring(branch_commits=3, reviewed_at_commits=0, threshold=_THRESHOLD)
        assert scene.events(EventType.plan_growth_revalidation) == [firing.event_data()]
        growth_prompt = execution.prompts[0]
        assert revalidation_reason(firing) in growth_prompt
        assert f'`{UNDECLARED}`' in _touched_section(growth_prompt)

    async def test_a_widening_pass_reaches_plan_and_metadata_files(self, tmp_path: Path) -> None:
        scene = await _grown_scene(tmp_path)

        await scene.execute_passes(_TEXT, passes=[_WIDENING_PASS, _IMPLEMENTER_PASS])

        assert UNDECLARED in scene.plan()['files']
        assert UNDECLARED in scene.metadata()['files']
        assert [event['trigger'] for event in scene.events(EventType.plan_revalidated)] == ['growth']

    async def test_the_allowance_is_spent_and_the_baseline_moved(self, tmp_path: Path) -> None:
        scene = await _grown_scene(tmp_path)

        await scene.execute_passes(_TEXT, passes=[_WIDENING_PASS, _IMPLEMENTER_PASS])

        assert scene.plan()[BRANCH_GROWTH_KEY] == {'reviewed_at_commits': 3, 'remaining': 0}

    async def test_the_bound_holds_across_dispatches(self, tmp_path: Path) -> None:
        scene = await _grown_scene(tmp_path)
        await scene.execute_passes(_TEXT, passes=[_WIDENING_PASS, _IMPLEMENTER_PASS])
        _grow(scene, _THRESHOLD, start=_THRESHOLD)

        again = await scene.execute_passes(_TEXT, passes=[_IMPLEMENTER_PASS])

        assert again.roles == ['implementer']
        assert len(scene.events(EventType.plan_growth_revalidation)) == 1

    async def test_a_spent_allowance_counts_no_commits(self, tmp_path: Path) -> None:
        scene = await _grown_scene(tmp_path)
        await scene.execute_passes(_TEXT, passes=[_WIDENING_PASS, _IMPLEMENTER_PASS])
        _grow(scene, _THRESHOLD, start=_THRESHOLD)

        with scene.own_commit_counts() as counts:
            again = await scene.execute_passes(_TEXT, passes=[_IMPLEMENTER_PASS])

        assert again.roles == ['implementer']
        assert counts == []

    async def test_a_pass_leaving_nothing_pending_ends_execute_without_the_implementer(
        self, tmp_path: Path,
    ) -> None:
        scene = await _grown_scene(tmp_path)
        newest, older, _ = scene.branch_commits()

        execution = await scene.execute_passes(
            _TEXT, passes=[[mark('step-1', older), mark('step-2', newest), confirm()]],
        )

        assert execution.outcome is WorkflowOutcome.DONE
        assert execution.roles == ['architect']
        assert execution.state is not WorkflowState.DONE
        assert len(scene.events(EventType.plan_growth_revalidation)) == 1
        assert [step['status'] for step in scene.plan()['steps']] == ['done', 'done']

    async def test_a_requested_revalidation_fires_once_more(self, tmp_path: Path) -> None:
        scene = await _grown_scene(tmp_path)
        await scene.execute_passes(
            _TEXT, passes=[[request_growth_revalidation(), confirm()], _IMPLEMENTER_PASS],
        )
        _grow(scene, _THRESHOLD, start=_THRESHOLD)

        again = await scene.execute_passes(_TEXT, passes=[[confirm()], _IMPLEMENTER_PASS])

        assert again.roles == ['architect', 'implementer']
        assert len(scene.events(EventType.plan_growth_revalidation)) == 2

    async def test_a_zero_threshold_never_fires(self, tmp_path: Path) -> None:
        scene = await _grown_scene(tmp_path, plan_growth_revalidation_commits=0)

        execution = await scene.execute_passes(_TEXT, passes=[_IMPLEMENTER_PASS])

        assert execution.roles == ['implementer']
        assert scene.events(EventType.plan_growth_revalidation) == []

    async def test_a_stacked_predecessor_s_commits_do_not_fire(self, tmp_path: Path) -> None:
        scene = AmendmentScene(tmp_path, plan_growth_revalidation_commits=_THRESHOLD)
        await scene.stack_on_predecessor(commits=_THRESHOLD + 1)
        await scene.seed_plan(_TEXT, _STEPS)

        execution = await scene.execute_passes(_TEXT, passes=[_IMPLEMENTER_PASS])

        assert execution.roles == ['implementer']
        assert scene.events(EventType.plan_growth_revalidation) == []

    async def test_a_refused_widen_requeues_before_the_implementer(self, tmp_path: Path) -> None:
        scene = await _grown_scene(tmp_path)

        execution = await scene.execute_passes(
            _TEXT, passes=[[deny_lock_grants(), *_WIDENING_PASS], _IMPLEMENTER_PASS],
        )

        assert execution.outcome is WorkflowOutcome.REQUEUED
        assert execution.terminal_reason == 'plan_blast_radius_lock_conflict'
        assert execution.roles == ['architect']

    async def test_an_unconfirmed_pass_stalls_restores_the_plan_and_stays_spent(
        self, tmp_path: Path,
    ) -> None:
        scene = await _grown_scene(tmp_path)
        pre_growth_steps = scene.plan()['steps']

        execution = await scene.execute_passes(
            _TEXT, passes=[[add_step('step-3', 'impl')], [add_step('step-4', 'impl')]],
        )

        assert execution.outcome is WorkflowOutcome.BLOCKED
        assert execution.block_category == 'planning_stalled'
        assert execution.roles == ['architect', 'architect']
        assert scene.plan()['steps'] == pre_growth_steps
        assert scene.plan()[BRANCH_GROWTH_KEY]['remaining'] == 0

    async def test_an_unreadable_own_commit_count_fails_closed(self, tmp_path: Path) -> None:
        scene = await _grown_scene(tmp_path)
        broken = AsyncMock(side_effect=RuntimeError('stack read failed'))

        with patch.object(scene.git_ops, 'own_delta_cut', broken):
            execution = await scene.execute_passes(_TEXT, passes=[_IMPLEMENTER_PASS])

        assert execution.roles == ['implementer']
        assert scene.events(EventType.plan_growth_revalidation) == []


@pytest.mark.defect('review:5732:7def1f72a3c3')
class TestASettledGrowthPassEndsTheDispatch:
    """An outcome a nested exit already settled reaches the merge-entry decision unchanged."""

    async def test_a_stalled_growth_pass_blocks_once(self, tmp_path: Path) -> None:
        scene = await _grown_scene(tmp_path)

        execution = await scene.execute_to_merge_entry(
            _TEXT, passes=[[add_step('step-3', 'impl')], [add_step('step-4', 'impl')]],
        )

        assert execution.outcome is WorkflowOutcome.BLOCKED
        assert execution.block_category == 'planning_stalled'
        assert scene.status_writes().count('blocked') == 1
        assert execution.roles == ['architect', 'architect']

    async def test_a_growth_pass_finding_the_task_on_main_ends_done_without_merging(
        self, tmp_path: Path,
    ) -> None:
        scene = AmendmentScene(tmp_path, plan_growth_revalidation_commits=_THRESHOLD)
        main_sha = scene.advance_main({PLAN_FILE: 'def greet(name):\n    return f"Hello, {name}"\n'})
        scene.rebase_onto_main()
        await scene.seed_plan(_TEXT, _STEPS)
        _grow(scene, _THRESHOLD)

        execution = await scene.execute_to_merge_entry(
            _TEXT, passes=[[report_already_done(main_sha)]],
        )

        assert execution.outcome is WorkflowOutcome.DONE
        assert execution.state is WorkflowState.DONE
        assert [call['kind'] for call in scene.marked_done()] == ['found_on_main']
        assert 'blocked' not in scene.status_writes()
        assert execution.roles == ['architect']

    async def test_a_lost_plan_keeps_its_own_block(self, tmp_path: Path) -> None:
        scene = AmendmentScene(tmp_path, plan_growth_revalidation_commits=0)
        await scene.seed_plan(_TEXT, _STEPS)

        execution = await scene.execute_to_merge_entry(_TEXT, passes=[[lose_plan()]])

        assert execution.outcome is WorkflowOutcome.BLOCKED
        assert scene.status_writes().count('blocked') == 1
        assert execution.terminal_reason == 'Implementer iteration left no confirmed plan'
