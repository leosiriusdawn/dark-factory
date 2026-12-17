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
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _git_fixtures import seed_repo
from _workflow_helpers import (
    GIT_REPO_SEED,
    FakeBriefing,
    FakeMcp,
    FakeScheduler,
    _config,
    _make_git_ops,
    lib_task_assignment,
)
from escalation.queue import EscalationQueue
from shared.api_health import ApiHealthGate
from shared.invocation_outcome import OK, ServerError

from orchestrator.api_health_config import ApiHealthConfig
from orchestrator.api_health_policy import ApiHealthPolicy
from orchestrator.config import UnblockAutoConfig
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome, build_workflow
from orchestrator.workflow_types import PublishedStewardOutcome, StewardResolved

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

TASK_ID = '42'
REASON = 'Execution iterations exhausted'
BOUND = 10.0


class _Wall:
    def __init__(self) -> None:
        self.now = datetime(2026, 12, 17, 12, 0, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.now


class _Config:
    def __init__(self) -> None:
        self.value = ApiHealthConfig()

    def __call__(self) -> ApiHealthConfig:
        return self.value


def _steward_class(queue: EscalationQueue) -> type:
    """A steward factory spy: each instance resolves the pending L0 as it starts."""

    class _Steward:
        instances: list[_Steward] = []

        def __init__(self, wt_path: Path, cfg_dir: Path | None) -> None:
            self._channel: asyncio.Queue[PublishedStewardOutcome] | None = None
            _Steward.instances.append(self)

        @property
        def escalation_in_hand(self) -> str | None:
            return None

        def set_outcome_channel(self, channel: asyncio.Queue[PublishedStewardOutcome]) -> None:
            self._channel = channel

        def set_wip_probe(self, probe: object) -> None:
            pass

        async def start(self) -> None:
            assert self._channel is not None
            for esc in queue.get_by_task(TASK_ID, status='pending', level=0):
                queue.resolve(esc.id, 'resolved by the stub steward', resolved_by='stub-steward')
                self._channel.put_nowait(
                    PublishedStewardOutcome(esc.id, StewardResolved('resolved')),
                )

        async def stop(self) -> None:
            pass

    return _Steward


class _Scene:
    def __init__(self, tmp_path: Path) -> None:
        self.tmp_path = tmp_path
        self.queue = EscalationQueue(tmp_path / 'queue')
        self.steward_cls = _steward_class(self.queue)
        self.wall = _Wall()
        self.config = _Config()
        self.gate = ApiHealthGate(wall_clock=self.wall)
        self.policy = ApiHealthPolicy(self.gate, self.config, wall_clock=self.wall)

    async def workflow(
        self, *, api_health: ApiHealthPolicy | None, with_steward: bool = True,
    ) -> TaskWorkflow:
        git_repo = seed_repo(self.tmp_path / 'repo', GIT_REPO_SEED)
        git_ops = _make_git_ops(git_repo)
        workflow = build_workflow(
            assignment=lib_task_assignment(TASK_ID),
            config=_config(git_repo, unblock_auto=UnblockAutoConfig(enabled=False)),
            git_ops=git_ops,
            scheduler=FakeScheduler(),
            briefing=FakeBriefing(),
            mcp=FakeMcp(),
            escalation_queue=self.queue,
            steward_factory=self.steward_cls if with_steward else None,
            api_health=api_health,
        )
        worktree = await git_ops.create_worktree(TASK_ID)
        workflow.worktree = worktree.path
        return workflow

    async def storm(self) -> None:
        for i in range(8):
            await self.policy.report(
                ServerError(status=529), task_id=f't{i % 3}', account='max-a', role='implementer',
            )
        assert self.gate.is_degraded

    async def probe_ok(self) -> None:
        await self.policy.report(OK(), task_id='t9', account='max-a', role='implementer')

    def pending_l0s(self) -> list:
        return self.queue.get_by_task(TASK_ID, status='pending', level=0)


async def _until(predicate, *, timeout: float = BOUND) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        if asyncio.get_running_loop().time() > deadline:
            raise AssertionError('condition not reached in time')
        await asyncio.sleep(0.01)


async def test_a_5xx_block_files_its_l0_and_defers_the_steward_until_close(tmp_path: Path) -> None:
    scene = _Scene(tmp_path)
    workflow = await scene.workflow(api_health=scene.policy)
    await scene.storm()

    mark = asyncio.create_task(workflow._mark_blocked(REASON, api_error_status=529))
    try:
        await _until(lambda: bool(scene.pending_l0s()))
        for _ in range(20):
            await asyncio.sleep(0)
        assert scene.steward_cls.instances == [], 'the steward must wait for the gate'
        assert not mark.done()

        await scene.probe_ok()
        for _ in range(20):
            await asyncio.sleep(0)
        assert scene.steward_cls.instances == [], 'Probing is still degraded'

        await scene.probe_ok()
        outcome = await asyncio.wait_for(mark, BOUND)
    finally:
        if not mark.done():
            mark.cancel()
    assert len(scene.steward_cls.instances) == 1
    assert outcome == WorkflowOutcome.REQUEUED


@pytest.mark.parametrize('status', [None, 403, 429])
async def test_a_non_5xx_block_starts_the_steward_at_once(tmp_path: Path, status: int | None) -> None:
    scene = _Scene(tmp_path)
    workflow = await scene.workflow(api_health=scene.policy)
    await scene.storm()

    outcome = await asyncio.wait_for(
        workflow._mark_blocked(REASON, api_error_status=status), BOUND,
    )
    assert len(scene.steward_cls.instances) == 1
    assert outcome == WorkflowOutcome.REQUEUED


async def test_a_disabled_policy_starts_the_steward_at_once(tmp_path: Path) -> None:
    scene = _Scene(tmp_path)
    workflow = await scene.workflow(api_health=scene.policy)
    await scene.storm()
    scene.config.value = ApiHealthConfig(enabled=False)

    outcome = await asyncio.wait_for(workflow._mark_blocked(REASON, api_error_status=529), BOUND)
    assert len(scene.steward_cls.instances) == 1
    assert outcome == WorkflowOutcome.REQUEUED


async def test_the_escape_starts_the_steward_at_once(tmp_path: Path) -> None:
    scene = _Scene(tmp_path)
    workflow = await scene.workflow(api_health=scene.policy)
    await scene.storm()
    scene.wall.now += timedelta(hours=3)

    outcome = await asyncio.wait_for(workflow._mark_blocked(REASON, api_error_status=529), BOUND)
    assert len(scene.steward_cls.instances) == 1
    assert outcome == WorkflowOutcome.REQUEUED


async def test_no_policy_keeps_todays_behaviour(tmp_path: Path) -> None:
    scene = _Scene(tmp_path)
    workflow = await scene.workflow(api_health=None)
    await scene.storm()

    outcome = await asyncio.wait_for(workflow._mark_blocked(REASON, api_error_status=529), BOUND)
    assert len(scene.steward_cls.instances) == 1
    assert outcome == WorkflowOutcome.REQUEUED


async def test_nothing_is_deferred_when_no_steward_would_start(tmp_path: Path) -> None:
    """With no steward factory there is no spawn to defer: the block ends as without a policy."""
    baseline_scene = _Scene(tmp_path / 'baseline')
    baseline = await baseline_scene.workflow(api_health=None, with_steward=False)
    expected = await asyncio.wait_for(baseline._mark_blocked(REASON, api_error_status=529), BOUND)

    scene = _Scene(tmp_path / 'degraded')
    workflow = await scene.workflow(api_health=scene.policy, with_steward=False)
    await scene.storm()

    outcome = await asyncio.wait_for(workflow._mark_blocked(REASON, api_error_status=529), BOUND)
    assert outcome == expected
