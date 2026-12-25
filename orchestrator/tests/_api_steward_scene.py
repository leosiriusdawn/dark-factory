"""A real ``TaskWorkflow`` blocking on a provider 5xx, with a steward spy (task 3327).

Shared by the workflow-level steward-deferral tests and the harness-level
gate integration test, so neither test file imports the other.  The scene owns
a real ``EscalationQueue``, an ``ApiHealthGate`` and an ``ApiHealthPolicy`` on a
settable wall clock and config, and builds workflows over a real worktree.
A workflow may instead be handed another policy, such as a harness's own.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path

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
from escalation.models import Escalation
from escalation.queue import EscalationQueue
from shared.api_health import ApiHealthGate
from shared.invocation_outcome import OK, ServerError

from orchestrator.api_health_config import ApiHealthConfig
from orchestrator.api_health_policy import ApiHealthPolicy
from orchestrator.config import UnblockAutoConfig
from orchestrator.workflow import TaskWorkflow, build_workflow
from orchestrator.workflow_types import PublishedStewardOutcome, StewardResolved

__all__ = ['BOUND', 'REASON', 'SettableConfig', 'SettableWall', 'StewardScene', 'steward_spy']

REASON = 'Execution iterations exhausted'
BOUND = 10.0


class SettableWall:
    """A wall clock the test moves by assigning ``now``."""

    def __init__(self) -> None:
        self.now = datetime(2026, 12, 17, 12, 0, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self.now


class SettableConfig:
    """An ``api_health`` config provider the test swaps by assigning ``value``."""

    def __init__(self) -> None:
        self.value = ApiHealthConfig()

    def __call__(self) -> ApiHealthConfig:
        return self.value


def steward_spy(queue: EscalationQueue, task_id: str) -> type:
    """A steward factory spy: each instance resolves *task_id*'s pending L0s as it starts."""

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
            for esc in queue.get_by_task(task_id, status='pending', level=0):
                queue.resolve(esc.id, 'resolved by the stub steward', resolved_by='stub-steward')
                self._channel.put_nowait(
                    PublishedStewardOutcome(esc.id, StewardResolved('resolved')),
                )

        async def stop(self) -> None:
            pass

    return _Steward


class StewardScene:
    """One task's blocking workflow, its escalation queue, steward spy and policy."""

    def __init__(self, tmp_path: Path, *, task_id: str = '42', general_run_slots: int = 3) -> None:
        self.tmp_path = tmp_path
        self.task_id = task_id
        self.general_run_slots = general_run_slots
        self.queue = EscalationQueue(tmp_path / 'queue')
        self.steward_cls = steward_spy(self.queue, task_id)
        self.wall = SettableWall()
        self.config = SettableConfig()
        self.gate = ApiHealthGate(wall_clock=self.wall)
        self.policy = ApiHealthPolicy(self.gate, self.config, wall_clock=self.wall)

    async def workflow(
        self, *, api_health: ApiHealthPolicy | None, with_steward: bool = True,
    ) -> TaskWorkflow:
        """A workflow for the scene's task, its worktree created, on a general pool of ``general_run_slots``."""
        git_repo = seed_repo(self.tmp_path / 'repo', GIT_REPO_SEED)
        git_ops = _make_git_ops(git_repo)
        workflow = build_workflow(
            assignment=lib_task_assignment(self.task_id),
            config=_config(
                git_repo,
                unblock_auto=UnblockAutoConfig(enabled=False),
                max_concurrent_tasks=self.general_run_slots,
            ),
            git_ops=git_ops,
            scheduler=FakeScheduler(),
            briefing=FakeBriefing(),
            mcp=FakeMcp(),
            escalation_queue=self.queue,
            steward_factory=self.steward_cls if with_steward else None,
            api_health=api_health,
        )
        worktree = await git_ops.create_worktree(self.task_id)
        workflow.worktree = worktree.path
        return workflow

    async def storm(self) -> None:
        """Trip the scene's own gate with a 529 storm across three tasks."""
        for i in range(8):
            await self.policy.report(
                ServerError(status=529), task_id=f't{i % 3}', account='max-a', role='implementer',
            )
        assert self.gate.is_degraded

    async def probe_ok(self) -> None:
        await self.policy.report(OK(), task_id='t9', account='max-a', role='implementer')

    def pending_l0s(self) -> list[Escalation]:
        return self.queue.get_by_task(self.task_id, status='pending', level=0)
