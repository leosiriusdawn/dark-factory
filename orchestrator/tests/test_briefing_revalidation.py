"""The revalidation brief's trigger framing and branch-touched section (task 5732).

``build_revalidation_prompt`` serves two triggers: a requeue after a lock
contention, and the growth of the task's own work. These tests pin which
section each argument assembles, not the template's prose.
"""
from __future__ import annotations

import pytest

from orchestrator.agents.briefing import BriefingAssembler
from orchestrator.agents.revalidation_briefing import branch_touched_action, revalidation_reason
from orchestrator.branch_growth import BranchTouched, GrowthFiring

_TOUCHED_HEADING = '## Files Touched On This Branch'
_TASK = {'id': '5732', 'title': 'Growth task', 'description': 'A task whose branch grows.'}
_PLAN = {
    'files': ['pkg/a.py'],
    'steps': [{'id': 'step-1', 'type': 'impl', 'description': 'x', 'status': 'pending'}],
}
_FIRING = GrowthFiring(branch_commits=27, reviewed_at_commits=4, threshold=20)
_LISTED = BranchTouched.read(('pkg/b.py',))


async def _brief(
    briefing: BriefingAssembler,
    *,
    growth: GrowthFiring | None = None,
    branch_touched: BranchTouched | None = None,
) -> str:
    return await briefing.build_revalidation_prompt(
        _TASK, _PLAN, ['pkg/a.py'], context='', growth=growth, branch_touched=branch_touched,
    )


@pytest.mark.asyncio
class TestBranchTouchedSection:
    async def test_every_touched_path_is_listed_untruncated(self, briefing: BriefingAssembler):
        touched = tuple(f'pkg/mod_{i:02d}.py' for i in range(41))

        prompt = await _brief(briefing, branch_touched=BranchTouched.read(touched))

        section = prompt.split(_TOUCHED_HEADING, 1)[1]
        assert all(f'`{path}`' in section for path in touched)

    async def test_an_unreadable_set_renders_its_reason_instead_of_a_list(self, briefing: BriefingAssembler):
        prompt = await _brief(briefing, branch_touched=BranchTouched.unreadable('CalledProcessError: rc=128'))

        section = prompt.split(_TOUCHED_HEADING, 1)[1]
        assert 'CalledProcessError: rc=128' in section

    async def test_no_touched_set_renders_no_section(self, briefing: BriefingAssembler):
        prompt = await _brief(briefing, branch_touched=None)

        assert _TOUCHED_HEADING not in prompt
        assert prompt == await briefing.build_revalidation_prompt(_TASK, _PLAN, ['pkg/a.py'], context='')

    async def test_a_listed_set_carries_the_action_item(self, briefing: BriefingAssembler):
        prompt = await _brief(briefing, branch_touched=_LISTED)

        assert branch_touched_action(_LISTED)
        assert branch_touched_action(_LISTED) in prompt.split('## Action', 1)[1]

    @pytest.mark.parametrize(
        'touched',
        [BranchTouched.unreadable('CalledProcessError: rc=128'), BranchTouched.read(()), None],
        ids=['unreadable', 'empty', 'absent'],
    )
    async def test_no_listed_files_means_no_action_item(
        self, briefing: BriefingAssembler, touched: BranchTouched | None,
    ):
        prompt = await _brief(briefing, branch_touched=touched)

        assert branch_touched_action(touched) == ''
        assert branch_touched_action(_LISTED) not in prompt


@pytest.mark.asyncio
class TestTriggerFraming:
    async def test_growth_replaces_the_requeue_framing(self, briefing: BriefingAssembler):
        prompt = await _brief(briefing, growth=_FIRING)

        assert revalidation_reason(_FIRING) in prompt
        assert revalidation_reason(None) not in prompt
        assert '27' in prompt and str(_FIRING.grown) in prompt
        assert 'request_growth_revalidation' in prompt

    async def test_no_growth_keeps_the_requeue_framing(self, briefing: BriefingAssembler):
        prompt = await _brief(briefing, growth=None)

        assert revalidation_reason(None) in prompt
        assert revalidation_reason(_FIRING) not in prompt
        assert 'request_growth_revalidation' not in prompt
