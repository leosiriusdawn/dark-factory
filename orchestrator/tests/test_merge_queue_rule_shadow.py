"""The batch rule's plan, recorded in shadow beside the batch the depth table sizes (task 11053).

plans/merge-pool-batches-prd.md 6.5: where the deep policy sizes a dispatch,
the rule's plan for the same front and waiting requests is written on the
owner's ``merge_observation`` row as ``rule_plan``, at rates fitted to the
events db's rows so far. The depth table still sizes every batch. Live lanes
over a real tmp repo (``_batch_state_scene.py``), observed through request
futures, ``snapshot()`` and the events db.
"""
from __future__ import annotations

from pathlib import Path

import pytest
from _batch_state_scene import chain_items, deep_scene, red_with, running, task_request
from _merge_lane_fakes import RestartScene, TreeKeyedVerifier
from _scan_scene import observations

from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane import MergeRequest
from orchestrator.merge_lane.batch_rule import Caps, batch_cost, going_costs
from orchestrator.merge_lane.rule_rates import start_rates

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_BATCH = ('S', 'B1', 'B2', 'B3')
_START = start_rates(MergeEvidenceConfig())


async def _requests(scene: RestartScene, *names: str) -> dict[str, MergeRequest]:
    return {name: await task_request(scene, name) for name in names}


def _all_pass() -> TreeKeyedVerifier:
    return TreeKeyedVerifier(red_with())


class TestTheShadowPlan:

    async def test_the_owner_records_the_rules_plan_and_the_depth_table_sizes_the_batch(
        self, tmp_path: Path,
    ) -> None:
        scene = deep_scene(tmp_path, merge_evidence=MergeEvidenceConfig())
        reqs = await _requests(scene, *_BATCH)
        async with running(scene, _all_pass()) as run:
            run.put(*reqs.values())
            statuses = {name: (await run.run.outcome(request)).status for name, request in reqs.items()}

        assert set(statuses.values()) == {'done'}
        assert chain_items(scene, 'S') == [4]
        [row] = observations(scene, 'S')
        plan = row['rule_plan']
        own = [member['request_id'] for member in row['tree']['members'] if member['own']]
        assert [member['request_id'] for member in plan['members']] == own
        assert {member['kind'] for member in plan['members']} == {'new'}
        assert (plan['scanning'], plan['converged']) == (False, True)
        assert plan['rates'] == _START.to_wire()
        assert plan['pass_chance'] == pytest.approx(0.86 ** 4)
        costs = going_costs(_START, caps=Caps.of(MergeEvidenceConfig()), scanning=False)
        assert plan['cost'] == pytest.approx(batch_cost(4, 0, _START, costs, scanning=False))

    async def test_a_dispatch_the_deep_policy_did_not_size_records_no_plan(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path, merge_evidence=MergeEvidenceConfig())
        scene.config.merge_deep.chain_cap = 0
        request = await task_request(scene, 'S')
        async with running(scene, _all_pass()) as run:
            run.put(request)
            assert (await run.run.outcome(request)).status == 'done'

        [row] = observations(scene, 'S')
        assert row['rule_plan'] is None

    async def test_the_snapshot_shows_the_rates(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path, merge_evidence=MergeEvidenceConfig())
        async with running(scene, _all_pass()) as run:
            rates = run.lane.snapshot()['rates']

        assert rates == _START.to_wire()
        assert set(rates['n']) == {'defect_rate', 'cleared_defect_rate', 'unscannable_share', 'scan_tree_cost'}

    async def test_a_later_batch_is_planned_at_rates_that_count_the_earlier_outcomes(
        self, tmp_path: Path,
    ) -> None:
        scene = deep_scene(tmp_path, merge_evidence=MergeEvidenceConfig())
        first = await _requests(scene, *_BATCH)
        second = await _requests(scene, 'C', 'D1', 'D2', 'D3')
        async with running(scene, _all_pass()) as run:
            run.put(*first.values())
            for request in first.values():
                assert (await run.run.outcome(request)).status == 'done'
            run.put(*second.values())
            for request in second.values():
                assert (await run.run.outcome(request)).status == 'done'

        [row] = observations(scene, 'C')
        rates = row['rule_plan']['rates']
        assert rates['n']['defect_rate'] == 4
        assert rates['defect_rate'] == pytest.approx((0 + 20 * 0.14) / (4 + 20))
