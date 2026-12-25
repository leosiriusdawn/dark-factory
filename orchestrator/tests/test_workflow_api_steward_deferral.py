"""A 5xx-attributed block defers its steward while the provider is degraded (task 3327).

PRD plans/server-side-api-error-handling-prd.md decision 12: while the
ApiHealthGate is degraded, a workflow blocked on a provider 5xx files its L0
as always but does not start a steward until the gate closes or the escape
clock (``api_health.max_open_before_l2_hours`` from the original trip) runs
out.  Every other block, and a disabled or absent policy, starts the steward
immediately as before.  These tests drive the real ``_mark_blocked`` with a
real worktree and a real ``EscalationQueue``.
"""

from __future__ import annotations

import asyncio
from datetime import timedelta
from pathlib import Path

import pytest
from _api_steward_scene import REASON, StewardScene
from _orch_helpers import wait_responsive
from _poll_responsive import poll_responsive

from orchestrator.api_health_config import ApiHealthConfig
from orchestrator.workflow import WorkflowOutcome

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]


async def test_a_5xx_block_files_its_l0_and_defers_the_steward_until_close(tmp_path: Path) -> None:
    scene = StewardScene(tmp_path)
    workflow = await scene.workflow(api_health=scene.policy)
    await scene.storm()

    mark = asyncio.create_task(workflow._mark_blocked(REASON, api_error_status=529))
    try:
        await poll_responsive(scene.pending_l0s, label='the 5xx block files its L0')
        for _ in range(20):
            await asyncio.sleep(0)
        assert scene.steward_cls.instances == [], 'the steward must wait for the gate'
        assert not mark.done()
        assert scene.policy.deferring_task_ids() == frozenset({scene.task_id})

        await scene.probe_ok()
        for _ in range(20):
            await asyncio.sleep(0)
        assert scene.steward_cls.instances == [], 'Probing is still degraded'

        await scene.probe_ok()
        outcome = await wait_responsive(mark, label='the deferred steward starts once the gate closes')
    finally:
        if not mark.done():
            mark.cancel()
    assert len(scene.steward_cls.instances) == 1
    assert outcome == WorkflowOutcome.REQUEUED
    assert scene.policy.deferring_task_ids() == frozenset()


async def test_a_single_run_slot_starts_the_steward_at_once(tmp_path: Path) -> None:
    """A deferral would hold the only general run slot, so the workflow's slot count refuses it."""
    scene = StewardScene(tmp_path, general_run_slots=1)
    workflow = await scene.workflow(api_health=scene.policy)
    await scene.storm()

    outcome = await wait_responsive(
        workflow._mark_blocked(REASON, api_error_status=529),
        label='a 5xx block on one run slot starts its steward at once',
    )
    assert len(scene.steward_cls.instances) == 1
    assert outcome == WorkflowOutcome.REQUEUED
    assert scene.gate.is_degraded


async def test_a_block_over_the_deferral_bound_starts_the_steward_at_once(tmp_path: Path) -> None:
    """With two run slots one other deferral already holds the only place a deferral may take."""
    scene = StewardScene(tmp_path, general_run_slots=2)
    workflow = await scene.workflow(api_health=scene.policy)
    await scene.storm()
    other = asyncio.create_task(
        scene.policy.wait_until_steward_allowed(529, task_id='other', general_run_slots=2),
    )
    try:
        await poll_responsive(
            lambda: other.done() or 'other' in scene.policy.deferring_task_ids(),
            label='the other block defers its steward',
        )
        assert not other.done()

        outcome = await wait_responsive(
            workflow._mark_blocked(REASON, api_error_status=529),
            label='a 5xx block over the bound starts its steward at once',
        )
    finally:
        other.cancel()
        await asyncio.gather(other, return_exceptions=True)
    assert len(scene.steward_cls.instances) == 1
    assert outcome == WorkflowOutcome.REQUEUED


@pytest.mark.parametrize('status', [None, 403, 429])
async def test_a_non_5xx_block_starts_the_steward_at_once(tmp_path: Path, status: int | None) -> None:
    scene = StewardScene(tmp_path)
    workflow = await scene.workflow(api_health=scene.policy)
    await scene.storm()

    outcome = await wait_responsive(
        workflow._mark_blocked(REASON, api_error_status=status),
        label='a non-5xx block starts its steward at once',
    )
    assert len(scene.steward_cls.instances) == 1
    assert outcome == WorkflowOutcome.REQUEUED


async def test_a_disabled_policy_starts_the_steward_at_once(tmp_path: Path) -> None:
    scene = StewardScene(tmp_path)
    workflow = await scene.workflow(api_health=scene.policy)
    await scene.storm()
    scene.config.value = ApiHealthConfig(enabled=False)

    outcome = await wait_responsive(
        workflow._mark_blocked(REASON, api_error_status=529),
        label='a disabled policy starts the steward at once',
    )
    assert len(scene.steward_cls.instances) == 1
    assert outcome == WorkflowOutcome.REQUEUED


async def test_the_escape_starts_the_steward_at_once(tmp_path: Path) -> None:
    scene = StewardScene(tmp_path)
    workflow = await scene.workflow(api_health=scene.policy)
    await scene.storm()
    scene.wall.now += timedelta(hours=3)

    outcome = await wait_responsive(
        workflow._mark_blocked(REASON, api_error_status=529),
        label='the escape starts the steward at once',
    )
    assert len(scene.steward_cls.instances) == 1
    assert outcome == WorkflowOutcome.REQUEUED


async def test_no_policy_keeps_todays_behaviour(tmp_path: Path) -> None:
    scene = StewardScene(tmp_path)
    workflow = await scene.workflow(api_health=None)
    await scene.storm()

    outcome = await wait_responsive(
        workflow._mark_blocked(REASON, api_error_status=529),
        label='with no policy the steward starts at once',
    )
    assert len(scene.steward_cls.instances) == 1
    assert outcome == WorkflowOutcome.REQUEUED


async def test_nothing_is_deferred_when_no_steward_would_start(tmp_path: Path) -> None:
    """With no steward factory there is no spawn to defer: the block ends as without a policy."""
    baseline_scene = StewardScene(tmp_path / 'baseline')
    baseline = await baseline_scene.workflow(api_health=None, with_steward=False)
    expected = await wait_responsive(
        baseline._mark_blocked(REASON, api_error_status=529),
        label='the block with no steward factory and no policy ends',
    )

    scene = StewardScene(tmp_path / 'degraded')
    workflow = await scene.workflow(api_health=scene.policy, with_steward=False)
    await scene.storm()

    outcome = await wait_responsive(
        workflow._mark_blocked(REASON, api_error_status=529),
        label='the block with no steward factory ends without deferring',
    )
    assert outcome == expected
