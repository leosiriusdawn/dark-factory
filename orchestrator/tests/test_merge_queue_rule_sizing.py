"""The batch rule sizes and fills every batch a live lane dispatches (tasks 11053, 11055).

plans/merge-pool-batches-prd.md 6.5: the rule picks the members of the
dispatching request's batch from the chainable pool, at rates fitted to the
events db's rows (or the start rates when ``fit_rates`` is off), and the batch
the lane builds is exactly that plan. Its plan is written on the owner's
``merge_observation`` row as ``rule_plan`` and its reason on the
``merge_verify`` row as ``chain_depth_reason`` with basis ``cost_rule``. Every
scene's ``chain_cap`` exceeds the size the rule chooses, so the cap does not
bound it. Live lanes over a real tmp repo (``_batch_state_scene.py``), observed
through request futures, ``snapshot()`` and the events db.
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pytest
from _batch_state_scene import (
    HoldingTreeVerifier,
    Running,
    batch_rows,
    chain_depth_reasons,
    chain_items,
    deep_scene,
    first_call,
    red_with,
    running,
    task_request,
)
from _merge_lane_fakes import RestartScene, TreeKeyedVerifier, pinned_batch_size
from _poll_responsive import poll_responsive
from _scan_scene import observations, recorded_rates

from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane import MergeRequest
from orchestrator.merge_lane.batch_rule import Caps, Kind, batch_cost, going_costs, plan_batch
from orchestrator.merge_lane.rule_rates import start_rates
from orchestrator.merge_pool_config import MergePoolConfig
from orchestrator.task_priority import TaskPriority

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_BATCH = ('S', 'B1', 'B2', 'B3')
_SETTINGS = MergeEvidenceConfig()
_START = start_rates(_SETTINGS)
_CAPS = Caps.of(_SETTINGS)
_AT_START_RATES = MergeEvidenceConfig(fit_rates=False)


async def _requests(scene: RestartScene, *names: str) -> dict[str, MergeRequest]:
    return {name: await task_request(scene, name) for name in names}


async def _statuses(run: Running, reqs: dict[str, MergeRequest]) -> dict[str, str]:
    return {name: (await run.run.outcome(request)).status for name, request in reqs.items()}


def _all_pass() -> TreeKeyedVerifier:
    return TreeKeyedVerifier(red_with())


def _own_members(row: dict[str, Any]) -> list[str]:
    return [member['request_id'] for member in row['tree']['members'] if member['own']]


def _plan_ids(row: dict[str, Any]) -> list[str]:
    return [member['request_id'] for member in row['rule_plan']['members']]


def _size(front: Kind, waiting: list[Kind], *, rates: Any = _START, scanning: bool = False) -> tuple[int, int]:
    plan = plan_batch(front, waiting, rates, caps=_CAPS, scanning=scanning)
    return plan.new, plan.cleared


def _pinned(*names: str) -> dict[str, TaskPriority]:
    """Each of *names* pinned in the order given, so the priority pool takes them in that order."""
    return {name: TaskPriority(tier='pinned', pin_order=order) for order, name in enumerate(names, start=1)}


class TestTheRuleSizesTheBatch:

    async def test_the_start_rates_size_a_new_front_and_the_plan_is_the_batch(self, tmp_path: Path) -> None:
        """B3: scanning off, a new front at q 0.14 takes four members; the table at the same
        pass estimate 0.86 gave three."""
        assert _size(Kind.NEW, [Kind.NEW] * 5) == (4, 0)
        scene = deep_scene(tmp_path, chain_cap=6, merge_evidence=_AT_START_RATES)
        reqs = await _requests(scene, *_BATCH, 'B4', 'B5')
        async with running(scene, _all_pass()) as run:
            run.put(*reqs.values())
            statuses = await _statuses(run, reqs)

        assert set(statuses.values()) == {'done'}
        assert chain_items(scene, 'S') == [4]
        assert chain_depth_reasons(scene, 'S') == [
            {'basis': 'cost_rule', 'pass_estimate': pytest.approx(0.86), 'row': None, 'queue_depth': 6},
        ]
        [row] = observations(scene, 'S')
        assert _plan_ids(row) == _own_members(row) == [reqs[name].request_id for name in _BATCH]
        plan = row['rule_plan']
        assert {member['kind'] for member in plan['members']} == {'new'}
        assert (plan['scanning'], plan['converged']) == (False, True)
        assert plan['rates'] == _START.to_wire()
        assert plan['pass_chance'] == pytest.approx(0.86 ** 4)
        costs = going_costs(_START, caps=_CAPS, scanning=False)
        assert plan['cost'] == pytest.approx(batch_cost(4, 0, _START, costs, scanning=False))

    async def test_a_pinned_size_holds_before_and_after_a_red_batch(self, tmp_path: Path) -> None:
        """Row 37: under B2's pin the first batch has four members; it is red, its members go
        alone, and the next batch of new requests has four again."""
        scene = deep_scene(tmp_path, chain_cap=12, merge_evidence=pinned_batch_size(4))
        reqs = await _requests(scene, *_BATCH, 'N1', 'N2', 'N3', 'N4')
        async with running(scene, TreeKeyedVerifier(red_with('B1'))) as run:
            run.put(*reqs.values())
            statuses = await _statuses(run, reqs)

        assert statuses == {**dict.fromkeys(reqs, 'done'), 'B1': 'blocked'}
        assert chain_items(scene, 'S')[0] == 4
        assert sorted(batch_rows(scene, 'alone')[0]['request_ids']) == sorted(reqs[n].request_id for n in _BATCH)
        assert chain_items(scene, 'N1') == [4]

    async def test_a_kill_switched_dispatch_records_no_plan_and_no_reason(self, tmp_path: Path) -> None:
        """Row 45: chain_cap 0 dispatches alone and the rule is not asked."""
        scene = deep_scene(tmp_path)
        scene.config.merge_deep.chain_cap = 0
        request = await task_request(scene, 'S')
        async with running(scene, _all_pass()) as run:
            run.put(request)
            assert (await run.run.outcome(request)).status == 'done'

        [row] = observations(scene, 'S')
        assert row['rule_plan'] is None
        assert chain_depth_reasons(scene, 'S') == [None]

    async def test_a_rule_that_raises_sends_each_dispatch_alone(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        """B4: caps the rule rejects make every plan raise, yet each request verifies and
        lands alone, with no plan and no reason recorded, and the fault is logged."""
        scene = deep_scene(tmp_path, chain_cap=4)
        scene.config.merge_evidence.max_fresh = 0
        reqs = await _requests(scene, 'S', 'B1')
        with caplog.at_level(logging.ERROR, logger='orchestrator.merge_lane'):
            async with running(scene, _all_pass()) as run:
                run.put(*reqs.values())
                statuses = await _statuses(run, reqs)

        assert statuses == {'S': 'done', 'B1': 'done'}
        assert chain_items(scene, 'S') == [1]
        [row] = observations(scene, 'S')
        assert row['rule_plan'] is None
        assert chain_depth_reasons(scene, 'S') == [None]
        assert any(
            record.levelno == logging.ERROR and 'plan for S raised' in record.getMessage()
            for record in caplog.records
        )

    async def test_the_snapshot_shows_the_rates(self, tmp_path: Path) -> None:
        scene = deep_scene(tmp_path, merge_evidence=_SETTINGS)
        async with running(scene, _all_pass()) as run:
            rates = run.lane.snapshot()['rates']

        assert rates == _START.to_wire()
        assert set(rates['n']) == {'defect_rate', 'cleared_defect_rate', 'unscannable_share', 'scan_tree_cost'}

    async def test_a_later_batch_is_sized_at_rates_that_count_the_earlier_outcomes(
        self, tmp_path: Path,
    ) -> None:
        """Row 46: the second batch's size is the rule's at the rates its plan records,
        fitted to the first batch's outcomes, with more requests waiting than that."""
        scene = deep_scene(tmp_path, chain_cap=12, merge_evidence=_SETTINGS)
        first = await _requests(scene, *_BATCH)
        second = await _requests(scene, 'C', 'D1', 'D2', 'D3', 'D4', 'D5', 'D6')
        async with running(scene, _all_pass()) as run:
            run.put(*first.values())
            assert set((await _statuses(run, first)).values()) == {'done'}
            run.put(*second.values())
            assert set((await _statuses(run, second)).values()) == {'done'}

        [row] = observations(scene, 'C')
        rates = recorded_rates(row['rule_plan']['rates'])
        assert rates.n.defect_rate == 4
        weight = _SETTINGS.rate_prior_weight
        assert rates.defect_rate == pytest.approx(weight * _START.defect_rate / (4 + weight))
        new, cleared = _size(Kind.NEW, [Kind.NEW] * 6, rates=rates)
        assert (cleared, new < len(second)) == (0, True)
        assert chain_items(scene, 'C') == [new]


class TestClearedRequestsRide:

    async def test_members_need_not_be_adjacent(self, tmp_path: Path) -> None:
        """Row 38: S's green batch lands S and B1, and the advance for B2 fails its CAS, so B2
        and B3 are cleared and return to the pool. C and D arrived while S's batch verified;
        the priority pool reads C, B2, D, B3. At q 0.14 with scanning off a new front takes
        only the new ones, so C batches D past the cleared B2 (all four were waiting at its
        dispatch); B2 and B3 stay cleared outside C's batch, and B2 batches B3 later."""
        assert _size(Kind.NEW, [Kind.CLEARED, Kind.NEW, Kind.CLEARED]) == (2, 0)
        cleared_front = _size(Kind.CLEARED, [Kind.CLEARED])
        scene = deep_scene(
            tmp_path, chain_cap=6, advance_fails_at=3, merge_evidence=_AT_START_RATES,
            merge_pool=MergePoolConfig(order='priority'),
        )
        reqs = await _requests(scene, *_BATCH)
        later = await _requests(scene, 'C', 'D')
        order = _pinned('S', 'B1', 'C', 'B2', 'D', 'B3')
        verifier = HoldingTreeVerifier(red_with(), hold=first_call(lambda files: 'S.txt' in files))
        async with running(scene, verifier, task_priority=order.__getitem__) as run:
            verifier.observe = lambda: _cleared_waiting(run)
            run.put(*reqs.values())
            await verifier.entered.wait()
            run.put(*later.values())
            await poll_responsive(
                lambda: {'C', 'D'} <= {request.task_id for request in run.lane.chain_snapshot()},
                label='C and D are in the pool',
            )
            verifier.release.set()
            statuses = await _statuses(run, {**reqs, **later})

        assert set(statuses.values()) == {'done'}
        assert {row['request_id'] for row in batch_rows(scene, 'cleared')} == {reqs['B2'].request_id, reqs['B3'].request_id}
        assert chain_items(scene, 'C') == [2]
        [reason] = chain_depth_reasons(scene, 'C')
        assert reason is not None and reason['queue_depth'] == 4
        [row] = observations(scene, 'C')
        assert _plan_ids(row) == _own_members(row) == [later['C'].request_id, later['D'].request_id]
        [while_c_verified] = [observed for owner, _files, observed in verifier.calls if owner == 'C']
        assert isinstance(while_c_verified, tuple)
        assert [(task, cleared) for task, _state, cleared in while_c_verified] == [('B2', True), ('B3', True)]
        assert chain_items(scene, 'B2') == [sum(cleared_front)]

    async def test_a_cleared_request_whose_branch_moved_is_sized_as_new(self, tmp_path: Path) -> None:
        """Row 34: B2 is cleared at the tip S's green batch merged, but its branch gains a
        commit while that batch verifies, so at its own dispatch it is new. A new front
        with the cleared B3 waiting goes alone at q 0.14 with scanning off, where a cleared
        front would take B3."""
        assert _size(Kind.NEW, [Kind.CLEARED]) == (1, 0)
        assert sum(_size(Kind.CLEARED, [Kind.CLEARED])) == 2
        scene = deep_scene(tmp_path, chain_cap=6, advance_fails_at=3, merge_evidence=_AT_START_RATES)
        reqs = await _requests(scene, *_BATCH)
        verifier = HoldingTreeVerifier(red_with(), hold=first_call(lambda files: 'S.txt' in files))
        async with running(scene, verifier) as run:
            run.put(*reqs.values())
            await verifier.entered.wait()
            (reqs['B2'].worktree / 'B2-more.txt').write_text('# more\n')
            await scene.git_ops.commit(reqs['B2'].worktree, 'B2 gains a commit')
            verifier.release.set()
            statuses = await _statuses(run, reqs)

        assert set(statuses.values()) == {'done'}
        assert reqs['B2'].request_id in {row['request_id'] for row in batch_rows(scene, 'cleared')}
        [row] = observations(scene, 'B2')
        assert row['rule_plan']['members'] == [{'request_id': reqs['B2'].request_id, 'kind': 'new'}]
        assert chain_items(scene, 'B2') == [1]


def _cleared_waiting(run: Running) -> tuple[tuple[str, str, bool], ...]:
    """B2's and B3's task ids, each with its state and whether it is cleared, in snapshot order."""
    return tuple(
        (entry['task_id'], entry['state'], entry['cleared_at'] is not None) for entry in run.lane.snapshot()['entries']
        if entry['task_id'] in {'B2', 'B3'}
    )
