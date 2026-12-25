"""A harness over a real git repository with starts on queued work switched on.

``plans/start-on-queued-work-prd.md`` section 5.5: the real Scheduler claims,
then the real ``Harness._run_slot`` -> ``build_workflow`` -> ``TaskWorkflow``
runs over a real :class:`GitOps` until the first agent call, which a
:class:`FirstAgentCall` stub answers by recording what that agent would see
and stopping the run.  Merge requests are opened on the harness's own
in-flight registry, so whatever the harness wires to it hears them.

The scheduler is ``_queued_work_rig.build_rig``'s, on a config with the
repository as project root, a zero-progress alarm at one requeue over no
span (so a requeue that counted toward it would alarm), and no sandbox.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from _orch_helpers import HermeticMcpSession
from _queued_work_rig import build_rig, offer, pending, rig_config, running
from _scheduler_owner import Schedulers
from _stacked_repo import commit_files, git, make_repo, rev_parse
from _workflow_helpers import built_prompt
from escalation.queue import EscalationQueue

from orchestrator.attempt_register import AttemptOrigin
from orchestrator.config import (
    EarlyStartConfig,
    GitConfig,
    SandboxConfig,
    TranscriptArchiveConfig,
    ZeroProgressRequeueConfig,
)
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.harness import Harness
from orchestrator.restored_hold import RestoredHoldKind
from orchestrator.run_reports import TaskReport
from orchestrator.scheduler import Scheduler, TaskAssignment
from orchestrator.slot_lease import SlotLease
from orchestrator.task_runtime import TaskRuntimeState


class StopAtFirstAgent(RuntimeError):
    """Raised by :class:`FirstAgentCall` once it has recorded the first agent call."""


@dataclass(frozen=True)
class AgentView:
    """What the first agent of a dispatch would have seen."""

    prompt: str
    cwd: Path
    head: str
    holders: dict[str, tuple[tuple[str, ...], tuple[str, ...]]]
    event_types: tuple[str, ...]
    #: The harness's runtime snapshot at that call, when the rig was given one to read.
    runtime: tuple[TaskRuntimeState, ...] = ()


class FirstAgentCall:
    """Stands in for ``orchestrator.workflow.invoke_with_cap_retry``, the agent CLI and its usage gate: records the first call, then stops the run."""

    def __init__(
        self,
        scheduler: Scheduler,
        store: EventStore,
        runtime: Callable[[], list[TaskRuntimeState]] | None = None,
    ) -> None:
        self._scheduler = scheduler
        self._store = store
        self._runtime = runtime
        self.view: AgentView | None = None

    async def __call__(self, **kwargs: Any) -> Any:
        prompt, cwd = await built_prompt(kwargs), Path(kwargs['cwd'])
        if self.view is None:
            self.view = AgentView(
                prompt=prompt,
                cwd=cwd,
                head=await rev_parse(cwd, 'HEAD'),
                holders=self._scheduler.lock_table.snapshot_holder_roles(),
                event_types=tuple(
                    event['event_type']
                    for event in self._store.fetch_events_after(tuple(EventType), 0, 100_000)
                ),
                runtime=tuple(self._runtime()) if self._runtime is not None else (),
            )
        raise StopAtFirstAgent('the first agent call is recorded')


class RecordingMcpSession(HermeticMcpSession):
    """A :class:`HermeticMcpSession` that keeps each ``update_task``'s arguments."""

    def __init__(self) -> None:
        super().__init__()
        self.updates: list[tuple[str, dict]] = []

    async def call_tool(self, name: str, arguments: dict, timeout: float = 30) -> dict:
        if name == 'update_task':
            metadata = arguments.get('metadata')
            parsed = json.loads(metadata) if isinstance(metadata, str) else dict(metadata or {})
            self.updates.append((str(arguments.get('id')), parsed))
        return await super().call_tool(name, arguments, timeout)

    def metadata_written(self, task_id: str) -> list[dict]:
        return [metadata for written_for, metadata in self.updates if written_for == task_id]


@dataclass(frozen=True)
class StatusWrite:
    task_id: str
    status: str
    held: bool


@dataclass(frozen=True)
class SlotRun:
    report: TaskReport | None
    agent: FirstAgentCall


@dataclass
class MonotonicClock:
    now: float = 1000.0

    def __call__(self) -> float:
        return self.now


@dataclass
class LaunchRig:
    harness: Harness
    scheduler: Scheduler
    store: EventStore
    git_ops: GitOps
    mcp: RecordingMcpSession
    escalations: EscalationQueue
    clock: MonotonicClock
    monkeypatch: pytest.MonkeyPatch
    status_writes: list[StatusWrite] = field(default_factory=list)
    queued: dict[str, dict] = field(default_factory=dict)

    @property
    def repo(self) -> Path:
        return self.git_ops.project_root

    async def main(self) -> str:
        return await rev_parse(self.repo, 'main')

    async def tip(self, task_id: str) -> str:
        return await rev_parse(self.repo, f'task/{task_id}')

    async def queue(
        self,
        task_id: str,
        files: tuple[str, ...],
        commits: Mapping[str, str],
        *,
        workflow: bool = True,
        dependencies: tuple[str, ...] = (),
    ) -> asyncio.Future:
        """*task_id* holds *files*, has committed *commits* on its branch, and has a live merge request.

        With *workflow* it is dispatched through the claim; without, its hold
        is a recovered request's, restored as recovery restores it.  Empty
        *commits* commit nothing: after a restart the branch is already there.
        """
        row = running(task_id, *files, dependencies=dependencies)
        if workflow:
            offer(self.scheduler, {**row, 'status': 'pending'}, *self.queued.values())
            assignment = await self.scheduler.acquire_next()
            assert assignment is not None and assignment.task_id == task_id, assignment
        else:
            taken = self.scheduler.restore_hold(
                task_id, list(files), reason='test', kind=RestoredHoldKind.RECOVERED_REQUEST,
                attempt_origin=AttemptOrigin.RECOVERED_REQUEST,
            )
            assert taken.acquired, taken
        if commits:
            await self.commit(task_id, commits)
        self.queued[task_id] = row
        return self.open_request(task_id)

    async def commit(self, task_id: str, commits: Mapping[str, str]) -> str:
        """Commit *commits* on *task_id*'s worktree, creating it from main the first time."""
        worktree = self.git_ops.worktree_base / task_id
        if not worktree.exists():
            await self.git_ops.create_worktree(task_id)
            await git(worktree, 'config', 'user.email', 'test@test.com')
            await git(worktree, 'config', 'user.name', 'Test')
        return await commit_files(worktree, dict(commits), f'{task_id}: own work')

    def open_request(self, task_id: str) -> asyncio.Future:
        future: asyncio.Future = asyncio.get_running_loop().create_future()
        assert self.harness._merge_inflight_registry.acquire(task_id, task_id, future)
        return future

    async def answer(self, future: asyncio.Future, *, ok: bool) -> None:
        if ok:
            future.set_result(None)
        else:
            future.set_exception(RuntimeError('the merge request failed'))
            future.exception()
        await asyncio.sleep(0)

    async def claim(self, task: dict) -> TaskAssignment | None:
        offer(self.scheduler, task, *self.queued.values())
        return await self.scheduler.acquire_next()

    async def run_slot(self, assignment: TaskAssignment) -> SlotRun:
        agent = FirstAgentCall(self.scheduler, self.store, self.harness.task_runtime_snapshot)
        self.monkeypatch.setattr('orchestrator.workflow.invoke_with_cap_retry', agent)
        permit = asyncio.Semaphore(1)
        await permit.acquire()
        lease = SlotLease(assignment.task_id, self.scheduler, permit)
        report = await self.harness._run_slot(assignment, lease)
        return SlotRun(report=report, agent=agent)

    async def launch(self, task: dict) -> SlotRun:
        assignment = await self.claim(task)
        assert assignment is not None and assignment.task_id == task['id'], assignment
        return await self.run_slot(assignment)

    def past_the_requeue_cooldown(self) -> None:
        """Every requeue arms ``requeue_cooldown_secs`` before its task is offered again; step the clock past it."""
        self.clock.now += self.scheduler.config.requeue_cooldown_secs + 1.0


async def build_launch_rig(
    schedulers: Schedulers,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    settle_poll_secs: float = 300.0,
    refusal_streak_pause: int = 5,
    git_ops: GitOps | None = None,
    requeue_cap: int | None = None,
) -> LaunchRig:
    """A harness whose scheduler, git, events and escalations are real, on a fresh repository.

    With *git_ops*, the harness runs over that repository instead: a second
    rig on the same *tmp_path* and *git_ops* is a restart, with a fresh
    Scheduler over the same repository, event store and escalation queue.
    *requeue_cap*, when given, overrides the config's code default.
    """
    if git_ops is None:
        git_ops = await make_repo(tmp_path / 'repo')
    overrides: dict[str, Any] = {} if requeue_cap is None else {'requeue_cap': requeue_cap}
    config = rig_config(
        git_ops.project_root,
        early_start=EarlyStartConfig(
            settle_poll_secs=settle_poll_secs, refusal_streak_pause=refusal_streak_pause,
        ),
        zero_progress_requeue=ZeroProgressRequeueConfig(threshold=1, min_span_seconds=0.0),
        sandbox=SandboxConfig(enabled=False),
        transcript_archive=TranscriptArchiveConfig(enabled=False),
        git=GitConfig(main_branch='main', branch_prefix='task/', remote='origin', worktree_dir='.worktrees'),
        **overrides,
    )
    with (
        patch('orchestrator.harness.McpLifecycle'),
        patch('orchestrator.harness.OverrideStore'),
        patch('orchestrator.harness.Scheduler'),
        patch('orchestrator.harness.BriefingAssembler'),
    ):
        harness = Harness(config)
    clock = MonotonicClock()
    mcp = RecordingMcpSession()
    escalations = tmp_path / 'escalations'
    rig = build_rig(
        schedulers,
        tmp_path, monkeypatch, config=config, mcp_session=mcp, time_source=clock, escalations=escalations,
    )
    queue = rig.scheduler.escalation_queue
    assert isinstance(queue, EscalationQueue)
    harness.scheduler = rig.scheduler
    harness.git_ops = git_ops
    harness.event_store = rig.store
    harness._escalation_queue = queue
    harness._run_id = 'run-1'
    monkeypatch.setattr('orchestrator.harness.HAS_STEWARD', False)
    for build in ('build_architect_prompt', 'build_implementer_prompt', 'build_debugger_prompt', 'build_merger_prompt'):
        setattr(harness.briefing, build, AsyncMock(return_value='Do the task.'))
    launch_rig = LaunchRig(
        harness=harness,
        scheduler=rig.scheduler,
        store=rig.store,
        git_ops=git_ops,
        mcp=mcp,
        escalations=queue,
        clock=clock,
        monkeypatch=monkeypatch,
    )

    async def record_status(task_id: str, status: str, *args: Any, **kwargs: Any) -> None:
        launch_rig.status_writes.append(
            StatusWrite(task_id, str(status), rig.scheduler.lock_table.is_held(task_id)),
        )

    monkeypatch.setattr(rig.scheduler, 'set_task_status', AsyncMock(side_effect=record_status))
    return launch_rig


__all__ = [
    'AgentView',
    'FirstAgentCall',
    'LaunchRig',
    'SlotRun',
    'StatusWrite',
    'build_launch_rig',
    'pending',
    'running',
]
