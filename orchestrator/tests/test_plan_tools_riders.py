"""The plan-tools rider surface: ``accept_rider``, ``decline_rider`` and rider-tagged steps.

plans/followup-riders-prd.md §4.2 and sketch rows 4 and 5. The rules are
``orchestrator/plan_riders.py``'s (``test_plan_riders.py``); these drive the registered tools.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _markup_helpers import INVOKE_CLOSER, closer
from fastmcp import Client
from fastmcp.exceptions import ToolError
from shared.followup_items import MAX_FOLLOWUP_ITEMS, FollowupItem

from orchestrator.artifacts import PlanState, TaskArtifacts
from orchestrator.mcp import plan_markup_stamp, plan_tools
from orchestrator.mcp.markup_sink import MarkupChannels
from orchestrator.plan_riders import RIDER_OFFERS_KEY, RIDERS_KEY, opened_pass
from orchestrator.riders import RiderOffer

pytestmark = pytest.mark.medium

R1, R2, R3 = 8601, 8602, 8603
A, B, C = 'pkg/a.py', 'pkg/b.py', 'pkg/c.py'


@pytest.fixture(autouse=True)
def _clear_pending_refusals() -> Iterator[None]:
    plan_markup_stamp.clear_pending()
    yield
    plan_markup_stamp.clear_pending()


def _offer(rider_id: int, *files: str, item_count: int = 1) -> RiderOffer:
    return RiderOffer(
        rider_id=rider_id, rank=1, keys=frozenset({'pkg'}), files=files, relation='none', declines=0,
        title=f'Rider {rider_id}', description='',
        items=tuple(
            FollowupItem(key=f'{rider_id}-{index}', summary='s', files=files, origin_task='501')
            for index in range(item_count)
        ),
    )


class PlanTools:
    """The registered plan-tools server over one worktree's plan."""

    def __init__(self, root: Path) -> None:
        self.artifacts = TaskArtifacts(root)
        self.artifacts.init('8500', 'Host', 'A host')
        self.server = plan_tools.create_server(self.artifacts, channels=MarkupChannels.production())

    async def call(self, tool: str, **arguments: Any) -> dict[str, Any]:
        async with Client(self.server) as client:
            result = await client.call_tool(tool, arguments)
        assert result.structured_content is not None
        return result.structured_content

    def plan(self) -> dict[str, Any]:
        return json.loads(self.plan_bytes())

    def plan_bytes(self) -> bytes:
        return self.artifacts.artifact_path('plan.json').read_bytes()

    def step_ids(self) -> list[str]:
        return [step['id'] for step in self.plan()['steps']]

    async def seed(self) -> None:
        """A confirmed host plan declaring A and B, with one step."""
        await self.call('create_plan', task_id='8500', title='Host', analysis='a', files=[A, B])
        await self.call('add_plan_step', step_id='step-1', step_type='impl', description='host work')
        assert (await self.call('confirm_plan'))['status'] == 'ok'

    def offer(self, *offers: RiderOffer, host_items: int = 0) -> None:
        self.artifacts.write_plan(opened_pass(
            self.artifacts.read_plan(), offers, host_keys={'pkg'}, host_item_count=host_items,
        ))

    async def add_rider_step(self, step_id: str, rider_id: int) -> None:
        added = await self.call(
            'add_plan_step', step_id=step_id, step_type='impl', description='rider work', rider_id=str(rider_id),
        )
        assert added['status'] == 'ok', added


@pytest_asyncio.fixture
async def tools(tmp_path: Path) -> PlanTools:
    """The seeded host plan, offering R1 (files A and C) and R2 (file B)."""
    built = PlanTools(tmp_path)
    await built.seed()
    built.offer(_offer(R1, A, C), _offer(R2, B))
    return built


async def _assert_refused(tools: PlanTools, code: str, tool: str, **arguments: str) -> None:
    before = tools.plan_bytes()

    answer = await tools.call(tool, **arguments)

    assert (answer['status'], answer['code']) == ('error', code), answer
    assert tools.plan_bytes() == before


@pytest.mark.asyncio
class TestAcceptRider:
    async def test_it_stores_the_verdict_and_declares_the_files(self, tools: PlanTools) -> None:
        await tools.add_rider_step('rider-1', R1)
        await tools.add_rider_step('rider-2', R1)
        await tools.call('confirm_plan')

        answer = await tools.call('accept_rider', rider_id=str(R1), step_ids='rider-1, rider-2')

        assert answer == {'status': 'ok', 'rider_id': R1, 'verdict': 'accept', 'added_files': [C]}
        plan = tools.plan()
        assert plan['files'] == [A, B, C]
        assert plan[RIDERS_KEY] == [{
            'rider_id': R1, 'verdict': 'accept', 'step_ids': ['rider-1', 'rider-2'], 'reason': '', 'note': '',
            'added_files': [C], 'merged_keys': [], 'authority': 'architect',
        }]
        stored = tools.artifacts.read_plan_model()
        assert stored is not None and stored.state is PlanState.CONFIRMED

    @pytest.mark.parametrize('rider_id', [str(R3), 'R1', '', '8601.0'], ids=['unoffered', 'text', 'blank', 'float'])
    async def test_row_4_an_unoffered_rider(self, tools: PlanTools, rider_id: str) -> None:
        await tools.add_rider_step('rider-1', R1)

        await _assert_refused(tools, 'not_offered', 'accept_rider', rider_id=rider_id, step_ids='rider-1')

    @pytest.mark.parametrize('step_ids', ['step-9', 'step-1', '', ' , '], ids=['absent', 'untagged', 'none', 'blanks'])
    async def test_row_4_an_unknown_step(self, tools: PlanTools, step_ids: str) -> None:
        await _assert_refused(tools, 'unknown_step', 'accept_rider', rider_id=str(R1), step_ids=step_ids)

    async def test_a_step_another_rider_claims(self, tools: PlanTools) -> None:
        await tools.add_rider_step('rider-2', R2)

        await _assert_refused(tools, 'step_claimed', 'accept_rider', rider_id=str(R1), step_ids='rider-2')

    async def test_row_5_a_rider_past_the_item_cap(self, tools: PlanTools) -> None:
        tools.offer(_offer(R2, B, item_count=2), host_items=MAX_FOLLOWUP_ITEMS - 1)
        await tools.add_rider_step('rider-2', R2)

        await _assert_refused(tools, 'items_cap', 'accept_rider', rider_id=str(R2), step_ids='rider-2')

    async def test_a_redeclared_file_loses_its_drop_record(self, tools: PlanTools) -> None:
        await tools.call('update_plan_metadata', files=[A, B, C])
        await tools.call('drop_plan_file', path=C, reason='not needed by the host')
        await tools.add_rider_step('rider-1', R1)

        await tools.call('accept_rider', rider_id=str(R1), step_ids='rider-1')

        assert tools.plan()['files'] == [A, B, C]
        assert tools.plan()['dropped_files'] == []


@pytest.mark.asyncio
class TestDeclineRider:
    async def test_it_stores_the_reason_and_keeps_the_confirmation(self, tools: PlanTools) -> None:
        answer = await tools.call(
            'decline_rider', rider_id=str(R1), reason='different_intent', note='another subsystem',
        )

        assert answer == {'status': 'ok', 'rider_id': R1, 'verdict': 'decline', 'reason': 'different_intent'}
        [verdict] = tools.plan()[RIDERS_KEY]
        assert (verdict['reason'], verdict['note'], verdict['authority']) == (
            'different_intent', 'another subsystem', 'architect',
        )
        stored = tools.artifacts.read_plan_model()
        assert stored is not None and stored.state is PlanState.CONFIRMED

    async def test_an_unoffered_rider(self, tools: PlanTools) -> None:
        await _assert_refused(
            tools, 'not_offered', 'decline_rider', rider_id=str(R3), reason='too_large', note='five modules',
        )

    @pytest.mark.parametrize('reason', ['no_verdict', 'stale_offer', 'pass_invalid', 'out_of_scope'])
    async def test_a_reason_that_is_not_the_architects(self, tools: PlanTools, reason: str) -> None:
        before = tools.plan_bytes()

        answer = await tools.call('decline_rider', rider_id=str(R1), reason=reason, note='n')

        assert answer['status'] == 'error'
        assert answer['allowed_reasons'] == [
            'different_intent', 'outside_plan_keys', 'too_large', 'already_done', 'other', 'items_cap',
        ]
        assert tools.plan_bytes() == before

    async def test_a_blank_note(self, tools: PlanTools) -> None:
        answer = await tools.call('decline_rider', rider_id=str(R1), reason='too_large', note=' ')

        assert (answer['status'], answer['field']) == ('error', 'note')

    async def test_envelope_markup_in_the_note_is_refused_by_the_guard(self, tools: PlanTools) -> None:
        before = tools.plan()

        with pytest.raises(ToolError) as refused:
            await tools.call(
                'decline_rider', rider_id=str(R1), reason='too_large',
                note='five modules' + closer('note') + '\n' + INVOKE_CLOSER + '\n',
            )

        payload = json.loads(str(refused.value))
        assert (payload['tool'], payload['field'], payload['outcome']) == ('decline_rider', 'note', 'rejected')
        after = tools.plan()
        after.pop(plan_markup_stamp.PLAN_MARKUP_REJECTIONS_KEY, None)
        assert after == before


@pytest.mark.asyncio
class TestRiderSteps:
    async def test_a_host_step_is_stored_as_before(self, tools: PlanTools) -> None:
        await tools.call('add_plan_step', step_id='step-2', step_type='test', description='more host work')

        assert tools.plan()['steps'][-1] == {
            'id': 'step-2', 'type': 'test', 'description': 'more host work', 'status': 'pending', 'commit': None,
            'reproduces': [], 'added_at': tools.plan()['steps'][-1]['added_at'],
        }

    async def test_a_rider_step_carries_its_rider_as_an_integer(self, tools: PlanTools) -> None:
        await tools.add_rider_step('rider-1', R1)

        assert tools.plan()['steps'][-1]['rider_id'] == R1

    @pytest.mark.parametrize('rider_id', [str(R3), 'one'], ids=['unoffered', 'text'])
    async def test_a_step_for_an_unoffered_rider(self, tools: PlanTools, rider_id: str) -> None:
        await _assert_refused(
            tools, 'not_offered', 'add_plan_step', step_id='rider-9', step_type='impl', description='d',
            rider_id=rider_id,
        )

    async def test_a_rider_accepted_in_an_earlier_pass_may_gain_a_step(self, tools: PlanTools) -> None:
        await tools.add_rider_step('rider-1', R1)
        await tools.call('accept_rider', rider_id=str(R1), step_ids='rider-1')
        tools.offer(_offer(R2, B))

        await tools.add_rider_step('rider-1b', R1)

        assert tools.step_ids() == ['step-1', 'rider-1', 'rider-1b']

    async def test_a_later_host_step_lands_before_the_pending_rider_steps(self, tools: PlanTools) -> None:
        await tools.add_rider_step('rider-1', R1)

        await tools.call('add_plan_step', step_id='step-2', step_type='impl', description='more host work')

        assert tools.step_ids() == ['step-1', 'step-2', 'rider-1']

    async def test_replacing_a_rider_step_keeps_its_rider(self, tools: PlanTools) -> None:
        await tools.add_rider_step('rider-1', R1)

        await tools.call('replace_plan_step', step_id='rider-1', step_type='test', description='rewritten')

        step = tools.plan()['steps'][-1]
        assert (step['description'], step['rider_id']) == ('rewritten', R1)


@pytest.mark.asyncio
class TestCreatePlanCarriesTheRiderRecords:
    async def test_a_re_plan_keeps_the_offers_and_verdicts(self, tools: PlanTools) -> None:
        await tools.call('decline_rider', rider_id=str(R1), reason='too_large', note='five modules')
        before = tools.plan()

        await tools.call('create_plan', task_id='8500', title='Host', analysis='again', files=[A, B])

        after = tools.plan()
        assert (after[RIDERS_KEY], after[RIDER_OFFERS_KEY]) == (before[RIDERS_KEY], before[RIDER_OFFERS_KEY])

    async def test_a_plan_without_them_gains_neither(self, tmp_path: Path) -> None:
        built = PlanTools(tmp_path)
        await built.seed()

        await built.call('create_plan', task_id='8500', title='Host', analysis='again', files=[A, B])

        assert not {RIDERS_KEY, RIDER_OFFERS_KEY} & set(built.plan())
