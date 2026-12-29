"""Scenes for the settle at merge entry (task 12590; plans/start-on-queued-work-prd.md section 5.6).

Shared by the settle's test files and the later start's, because a test file
never imports another test file.  Builders and recording
fakes only: nothing here asserts a test's expectation.

The module scene (:func:`build_settle_scene`), oldest first:
  main M0: base.txt
  task/<P>: for each predecessor P, one commit adding <p>.txt   -> P's tip
  base: build_base(main, the predecessors' tips), its edges recorded
  task/N: created on the base by GitOps.create_worktree(stack_on=...),
          one own commit adding n.txt; the ledger names the base
The predecessors are claimed and sealed in the real scheduler's attempt
register, holding ``<p>.py``; N is claimed after them, built on each, and so
its attempt serial is the moment it was built on them.  N's
early_start_dispatched row names the base, main and the edges, as the launch
writes it.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import functools
import json
import re
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest
from _git import run as _run
from _merge_lane_fakes import (
    FakeVerifier,
    LaneRun,
    VerifyScript,
    hangs_until,
    make_lane,
    running_lane,
)
from _merge_worker_drive import make_merge_request
from _orch_helpers import MERGE_RESULT_TIMEOUT
from _poll_responsive import poll_responsive
from _queued_work_launch_rig import LaunchRig, build_launch_rig
from _queued_work_rig import Rig, build_rig, offer, rig_config, running
from _scheduler_owner import Schedulers
from _stacked_repo import (
    G_FILE,
    G_RESOLVED,
    add_worktree,
    commit_files,
    git,
    make_repo,
    merge_main_resolving,
    rev_parse,
)
from _workflow_helpers import agent_side_artifacts, built_prompt
from escalation.queue import EscalationQueue

from orchestrator.agents.invoke import AgentResult
from orchestrator.attempt_register import AttemptId, AttemptOrigin, AttemptRegister
from orchestrator.branch_stack import BaseEdge, StackBaseLedger, StackTarget
from orchestrator.branch_stack import EdgeKind as BaseEdgeKind
from orchestrator.config import EarlyStartConfig, OrchestratorConfig
from orchestrator.dispatch_base import MergerDisposition
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps
from orchestrator.lock_table import EdgeKind
from orchestrator.mcp.verdict_tools import _submit_merge_disposition, _submit_review_verdict
from orchestrator.merge_lane import MergeLane
from orchestrator.merge_lane.intake import register_and_enqueue_merge_request
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.merge_lane.worker import InFlightMergeRegistry
from orchestrator.own_work_replay import OwnWorkReplay
from orchestrator.queued_work_settle import (
    HaltedLanePort,
    QueuedWorkSettle,
    SettleEntry,
    read_settle_entry,
)
from orchestrator.run_reports import TaskReport
from orchestrator.scheduler import Scheduler
from orchestrator.slot_lease import SlotLease
from orchestrator.stack_base_builder import (
    BaseOrigin,
    BaseTip,
    BuiltBase,
    build_base,
    read_base_origin,
)
from orchestrator.verify import VerifyResult
from orchestrator.workflow_types import PublishedStewardOutcome, StewardResolved

N = 'N'
N_BRANCH = 'task/N'
N_FILE = 'n.txt'


def own_file(task_id: str) -> str:
    return f'{task_id.lower()}.txt'


def key_of(task_id: str) -> str:
    return f'{task_id.lower()}.py'


@dataclass
class VirtualClock:
    """A monotonic clock that only the test, or the wait port, moves."""

    now: float = 1000.0

    def __call__(self) -> float:
        return self.now


@dataclass
class VirtualWait:
    """The settle's wait port on the virtual clock: no sleeps.

    ``wait(change, timeout)`` answers True as soon as *change* completes, and
    False once the test calls :meth:`elapse`, which moves the clock by the
    timeout of the wait in progress.  ``timeouts`` records each wait's bound.
    """

    clock: VirtualClock
    timeouts: list[float] = field(default_factory=list)
    _elapsed: asyncio.Event = field(default_factory=asyncio.Event)
    waiting: asyncio.Event = field(default_factory=asyncio.Event)

    async def __call__(self, change: Awaitable[int], timeout: float) -> bool:
        self.timeouts.append(timeout)
        changed = asyncio.ensure_future(change)
        elapsed = asyncio.ensure_future(self._elapsed.wait())
        self.waiting.set()
        try:
            await asyncio.wait({changed, elapsed}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            self.waiting.clear()
            for pending in (changed, elapsed):
                pending.cancel()
        if changed.done() and not changed.cancelled():
            return True
        self._elapsed.clear()
        self.clock.now += timeout
        return False

    async def elapse(self) -> None:
        """Let the wait in progress time out, once the settle is waiting."""
        await self.waiting.wait()
        self._elapsed.set()
        await asyncio.sleep(0)


@dataclass
class ScriptedVerify:
    """The settle's verify port: answers green or red per call, in order (green once the script runs out)."""

    script: list[bool] = field(default_factory=list)
    calls: int = 0

    async def __call__(self) -> bool:
        self.calls += 1
        return self.script.pop(0) if self.script else True


@dataclass
class ScriptedMerger:
    """The settle's merger port: resolves a paused replay by writing *resolution* to each conflicted path and staging it, or declines."""

    resolution: str | None = None
    calls: list[OwnWorkReplay] = field(default_factory=list)

    async def __call__(self, paused: OwnWorkReplay) -> MergerDisposition:
        self.calls.append(paused)
        if self.resolution is None:
            return MergerDisposition(resolved=False, reason='the merger declined')
        for path in paused.conflicted_paths:
            (paused.worktree / path).write_text(self.resolution)
        await git(paused.worktree, 'add', '--', *paused.conflicted_paths)
        return MergerDisposition(resolved=True, reason='resolved')


@dataclass
class SettleScene:
    git_ops: GitOps
    rig: Rig
    escalations: EscalationQueue
    clock: VirtualClock
    config: OrchestratorConfig
    base: str
    main_at_start: str
    edges: tuple[BaseEdge, ...]
    n_worktree: Path

    @property
    def root(self) -> Path:
        return self.git_ops.project_root

    @property
    def store(self) -> EventStore:
        return self.rig.store

    @property
    def register(self) -> AttemptRegister:
        return self.rig.scheduler.attempts

    @property
    def ledger(self) -> StackBaseLedger:
        return StackBaseLedger(self.root, _run)

    def attempt(self, task_id: str) -> AttemptId:
        attempt = self.register.current(task_id)
        assert attempt is not None, task_id
        return attempt

    def worktree(self, task_id: str) -> Path:
        return self.git_ops.worktree_base / task_id

    async def tip(self, task_id: str) -> str:
        return await rev_parse(self.root, f'task/{task_id}')

    async def main(self) -> str:
        return await rev_parse(self.root, 'main')

    async def advance_main(self, name: str = 'm1.txt') -> str:
        return await commit_files(self.root, {name: f'{name}\n'}, f'main advances: {name}')

    async def land_as_built_on(self, task_id: str) -> str:
        """Merge *task_id*'s tip into main, as the lane lands an unchanged request."""
        await git(self.root, 'merge', '--no-ff', '-m', f'land task/{task_id}', f'task/{task_id}')
        return await self.main()

    async def land_changed(self, task_id: str, *, state: str = 'done') -> str:
        """Land *task_id*'s work changed, on a moved main, and write the lane's merge_finalized row.

        Main moves, then takes a commit that writes *task_id*'s file with other
        content (a later submission, or a re-applied landing that resolved a
        conflict), so the built-on tip is not on main by patch id.  The row
        names that commit for ``done`` and no commit for ``already_merged``,
        as the lane writes them.
        """
        await self.advance_main(f'before-{task_id.lower()}.txt')
        merge_sha = await commit_files(
            self.root, {own_file(task_id): f'{task_id} as landed\n'}, f'land task/{task_id} changed',
        )
        self.record_landing(task_id, state=state, merge_sha=merge_sha if state == 'done' else None)
        return merge_sha

    async def land_rebased(self, task_id: str, *, with_row: bool = True) -> str:
        """Land *task_id*'s work rebased onto a moved main, as advance_main's
        rebased landing does, and (when *with_row*) write the lane's
        merge_finalized row naming the merge; returns the merge sha.

        Main moves; the task's branch is reset onto it and its one recorded
        edge commit is cherry-picked; main then merges the branch --no-ff.  So
        the built-on tip is never on main, though its patch is (task 14988).
        """
        [edge] = [edge for edge in self.edges if edge.task == task_id]
        await self.advance_main(f'before-{task_id.lower()}.txt')
        worktree = self.worktree(task_id)
        await git(worktree, 'reset', '--hard', 'main')
        await git(worktree, 'cherry-pick', edge.tip)
        await git(self.root, 'merge', '--no-ff', '-m', f'Merge task/{task_id} into main', f'task/{task_id}')
        merge_sha = await self.main()
        if with_row:
            self.record_landing(task_id, state='done', merge_sha=merge_sha)
        return merge_sha

    def record_landing(self, task_id: str, *, state: str, merge_sha: str | None) -> None:
        """Write the lane's merge_finalized row for *task_id*, naming *merge_sha*."""
        self.store.emit(
            EventType.merge_finalized, task_id=task_id,
            data={
                'request_id': f'req-{task_id}', 'branch': f'task/{task_id}', 'state': state,
                'merge_sha': merge_sha,
            },
        )

    def reopen(self, task_id: str) -> None:
        """*task_id*'s request was answered failed: its attempt works again."""
        self.register.work(self.attempt(task_id))

    async def reseal(self, task_id: str, *, new_tip: bool) -> str:
        """*task_id* resubmits, on a new commit when *new_tip*; returns its tip."""
        if new_tip:
            await commit_files(
                self.worktree(task_id), {own_file(task_id): f'{task_id} again\n'}, f'{task_id}: rework',
            )
        self.register.seal(self.attempt(task_id))
        return await self.tip(task_id)

    def end(self, task_id: str) -> None:
        self.register.end(self.attempt(task_id))

    async def n_merges_main_over_a_conflict(self) -> str:
        """N writes g.txt, main writes it otherwise, and N merges main, resolving
        g.txt to both lines (task 14699); returns the main N merged."""
        await commit_files(self.n_worktree, {G_FILE: 'n\n'}, 'N: write g.txt')
        await commit_files(self.root, {G_FILE: 'x\n'}, 'main writes g.txt')
        return await merge_main_resolving(self.n_worktree, {G_FILE: G_RESOLVED})

    async def n_merges_branch(self, task_id: str) -> str:
        """N merges task/<task_id>, unlanded work of one commit from main; returns its tip."""
        worktree = await add_worktree(self.git_ops, task_id, 'main')
        tip = await commit_files(worktree, {own_file(task_id): f'{task_id}\n'}, f'{task_id}: own work')
        await git(self.n_worktree, 'merge', '--no-edit', f'task/{task_id}')
        return tip


def _hold_scene_locks(rig: Rig, built_on: Iterable[tuple[str, EdgeKind]], *, origin: AttemptOrigin) -> None:
    """The scene's register and lock table: each of *built_on* sealed holding its key, then N claimed built on each.

    Each predecessor's attempt has *origin*: a claim, sealed at once, or (after
    a restart) a recovered request, which starts sealed.
    """
    predecessors = tuple(built_on)
    for task_id, _kind in predecessors:
        rig.claim(task_id, origin)
        assert rig.scheduler.lock_table.try_acquire(task_id, [key_of(task_id)]), task_id
        if origin is AttemptOrigin.CLAIM:
            rig.seal(task_id)
    n_keys = [key_of(task_id) for task_id, kind in predecessors if kind is EdgeKind.LOCK]
    rig.claim(N)
    n_edges = [
        edge
        for kind in (EdgeKind.LOCK, EdgeKind.DEPENDENCY)
        for edge in rig.edges(N, *(task_id for task_id, edge_kind in predecessors if edge_kind is kind), kind=kind)
    ]
    assert rig.scheduler.lock_table.try_acquire(N, [*n_keys, 'n.py'], edges=n_edges), n_edges


async def build_settle_scene(
    schedulers: Schedulers,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    built_on: Iterable[tuple[str, EdgeKind]] = (('S', EdgeKind.LOCK),),
    early_start: EarlyStartConfig | None = None,
) -> SettleScene:
    """The module scene (module docstring): N built on each of *built_on*, sealed in that order."""
    predecessors = tuple(built_on)
    git_ops = await make_repo(tmp_path / 'repo')
    overrides = {} if early_start is None else {'early_start': early_start}
    config = rig_config(git_ops.project_root, **overrides)
    clock = VirtualClock()
    rig = build_rig(
        schedulers, tmp_path, monkeypatch, config=config, time_source=clock, escalations=tmp_path / 'escalations',
    )
    queue = rig.scheduler.escalation_queue
    assert isinstance(queue, EscalationQueue)

    tips: list[BaseTip] = []
    for order, (task_id, kind) in enumerate(predecessors):
        worktree = await add_worktree(git_ops, task_id, 'main')
        tip = await commit_files(worktree, {own_file(task_id): f'{task_id}\n'}, f'{task_id}: own work')
        tips.append(BaseTip(BaseEdge(task_id, tip, BaseEdgeKind(kind.value)), float(order)))
    _hold_scene_locks(rig, predecessors, origin=AttemptOrigin.CLAIM)

    built = await build_base(_run, git_ops.project_root, main='main', tips=tips)
    assert isinstance(built, BuiltBase), built
    await git_ops.create_worktree(N, stack_on=StackTarget(f'{N_BRANCH}+queued-work', built.commit))
    n_worktree = git_ops.worktree_base / N
    await git(n_worktree, 'config', 'user.email', 'test@test.com')
    await git(n_worktree, 'config', 'user.name', 'Test')
    await commit_files(n_worktree, {N_FILE: 'n\n'}, 'N: own work')
    edges = tuple(tip.edge for tip in built.tips)
    rig.store.emit(
        EventType.early_start_dispatched, task_id=N,
        data={
            'base': built.commit, 'main': built.main,
            'edges': [{'task_id': edge.task, 'kind': edge.kind.value, 'tip': edge.tip} for edge in edges],
        },
    )
    return SettleScene(
        git_ops=git_ops, rig=rig, escalations=queue, clock=clock, config=config, base=built.commit,
        main_at_start=built.main, edges=edges, n_worktree=n_worktree,
    )


async def restart_settle_scene(
    scene: SettleScene, schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> SettleScene:
    """*scene* after a restart: a fresh Scheduler over the same repository, event store and escalation dir.

    The register is rebuilt from what the ledger names now: each task an edge
    of N's recorded base names is a recovered request, sealed and holding its
    key, and N is claimed built on each.  The returned scene's ``base``,
    ``edges`` and ``main_at_start`` describe that recorded base, which is not
    the dispatch-time one when a settle re-stacked N since.
    """
    record = await scene.ledger.read(N_BRANCH)
    assert record.base is not None, record
    read = await scene.ledger.edges_of(record.base)
    assert read.edges, read
    rig = build_rig(
        schedulers, tmp_path, monkeypatch, config=scene.config, time_source=scene.clock,
        escalations=tmp_path / 'escalations',
    )
    queue = rig.scheduler.escalation_queue
    assert isinstance(queue, EscalationQueue)
    recorded = sorted(read.edges, key=lambda edge: edge.task)
    _hold_scene_locks(
        rig, [(edge.task, EdgeKind(edge.kind.value)) for edge in recorded], origin=AttemptOrigin.RECOVERED_REQUEST,
    )
    origin = await read_base_origin(_run, scene.root, record.base, merges=len(recorded))
    assert isinstance(origin, BaseOrigin), origin
    return dataclasses.replace(
        scene, rig=rig, escalations=queue,
        base=record.base, main_at_start=origin.main, edges=tuple(recorded),
    )


async def settle_until(condition: Callable[[], bool], *, within_secs: float = MERGE_RESULT_TIMEOUT) -> None:
    """Real time, not loop turns: each round of the settle runs real git subprocesses."""
    await poll_responsive(condition, timeout=within_secs, label='the settle reaches the expected point')


@dataclass
class Settling:
    """One settle of N on the scene, run as a task, with its ports."""

    scene: SettleScene
    wait: VirtualWait
    verify: ScriptedVerify = field(default_factory=ScriptedVerify)
    merger: ScriptedMerger = field(default_factory=ScriptedMerger)
    windows_left: list[float] = field(default_factory=list)
    #: ``len(windows_left)`` at each verify call: how many window leaves preceded it.
    windows_left_at_verify: list[int] = field(default_factory=list)
    run: Callable[..., Awaitable[tuple[int, str, str]]] = _run
    #: The entry the settle starts on; today's merge-entry read of the scene when None.
    entry: SettleEntry | None = None
    #: The settle's entry reader; the scene's ledger, read for a marked N, when None.
    read_entry: Callable[[], Awaitable[SettleEntry]] | None = None
    #: The settle's halted-lane read (a main-health fix's); none when None.
    halted_lane_waiter: HaltedLanePort | None = None
    #: The settle; built by the first start().
    settle: QueuedWorkSettle | None = None
    task: asyncio.Task | None = None

    async def _leave_window(self) -> None:
        self.windows_left.append(self.scene.clock.now)

    async def _verify(self) -> bool:
        self.windows_left_at_verify.append(len(self.windows_left))
        return await self.verify()

    async def start(self) -> None:
        """Run the settle as a task; a later call runs the SAME settle again.

        That is the workflow's way back:
        orchestrator/src/orchestrator/workflow.py::TaskWorkflow._run_settle
        keeps its settle across merge entries, so a merge entry after a VerifyRed calls run() again
        on the instance that answered it.
        """
        if self.settle is None:
            self.settle = await self._build()
        self.task = asyncio.create_task(self.settle.run())

    async def _build(self) -> QueuedWorkSettle:
        entry = self.entry if self.entry is not None else await read_settle_entry(
            self.scene.ledger, N_BRANCH, marked=False,
        )
        read_entry = self.read_entry or functools.partial(
            read_settle_entry, self.scene.ledger, N_BRANCH, marked=True,
        )
        return QueuedWorkSettle(
            N,
            entry,
            read_entry=read_entry,
            worktree=self.scene.n_worktree,
            git_ops=self.scene.git_ops,
            run=self.run,
            scheduler=self.scene.rig.scheduler,
            events=self.scene.store,
            escalations=self.scene.escalations,
            config=self.scene.config,
            verify=self._verify,
            merger=self.merger,
            wait=self.wait,
            leave_pre_enqueue_window=self._leave_window,
            monotonic=self.scene.clock,
            halted_lane_waiter=self.halted_lane_waiter,
        )

    async def waits(self, count: int) -> None:
        """Until the settle has begun its *count*-th wait (it is waiting now); counted across runs."""
        await settle_until(lambda: len(self.wait.timeouts) >= count and self.wait.waiting.is_set())
        assert len(self.wait.timeouts) == count, self.wait.timeouts

    async def stop(self) -> None:
        assert self.task is not None
        self.task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await self.task


# --- the boundary scene -----------------------------------------------------

_LABEL = re.compile(r'Task (?P<task>\S+) \[(?P<role>[^\]]+)\]')


@dataclass(frozen=True)
class AgentCall:
    """One call of an agent role, as :class:`ScriptedAgents` saw it."""

    task_id: str
    role: str
    cwd: Path
    prompt: str
    head: str
    rebasing: bool


@dataclass
class ScriptedAgents:
    """Stands in for ``orchestrator.workflow.invoke_with_cap_retry`` for every role.

    The architect plans one impl step over the files of ``work[task]``; the
    implementer commits ``work[task]`` and marks its steps done; the debugger
    commits ``fixes[task]`` (a file of its own, numbered per call, by default); every reviewer
    passes; the merger writes ``resolutions[task]`` to each conflicted path of
    a paused replay and stages it, or declines when the task has none.  A task
    in ``blocking_dependencies`` has its first architect report a blocking
    dependency on the task named there instead of planning.
    """

    work: dict[str, dict[str, str]] = field(default_factory=dict)
    fixes: dict[str, dict[str, str]] = field(default_factory=dict)
    resolutions: dict[str, str] = field(default_factory=dict)
    blocking_dependencies: dict[str, str] = field(default_factory=dict)
    calls: list[AgentCall] = field(default_factory=list)
    #: Called with each call once it is recorded, before the role acts.
    on_call: Callable[[AgentCall], None] | None = None
    #: Awaited with the task's worktree once the implementer has committed ``work[task]``.
    after_work: dict[str, Callable[[Path], Awaitable[None]]] = field(default_factory=dict)

    def roles(self, task_id: str) -> list[str]:
        return [call.role for call in self.calls if call.task_id == task_id]

    async def __call__(self, usage_gate: object = None, label: str = '', **kwargs: Any) -> AgentResult:
        match = _LABEL.match(label)
        assert match is not None, label
        task_id, role = match['task'], match['role']
        cwd = Path(kwargs['cwd'])
        git_dir = Path((await git(cwd, 'rev-parse', '--absolute-git-dir')).strip())
        self.calls.append(AgentCall(
            task_id=task_id, role=role, cwd=cwd, prompt=await built_prompt(kwargs),
            head=await rev_parse(cwd, 'HEAD'),
            rebasing=(git_dir / 'rebase-merge').exists() or (git_dir / 'rebase-apply').exists(),
        ))
        if self.on_call is not None:
            self.on_call(self.calls[-1])
        if role == 'architect' and task_id in self.blocking_dependencies:
            return self._report_blocking_dependency(cwd, self.blocking_dependencies.pop(task_id))
        if role == 'architect':
            return self._plan(task_id, cwd)
        if role == 'implementer':
            return await self._implement(task_id, cwd)
        if role == 'debugger':
            # Numbered by default, so a second fix is a commit too.
            fixed = len([call for call in self.calls if call.task_id == task_id and call.role == 'debugger'])
            fix = self.fixes.get(task_id) or {f'{task_id.lower()}-fix.txt': f'fixed {fixed}\n'}
            await commit_files(cwd, fix, f'{task_id}: fix')
            return AgentResult(success=True, output='Fixed', cost_usd=0.1)
        if role.startswith('reviewer'):
            return self._review(role, cwd, str(kwargs.get('session_id') or 'sid'))
        if role == 'merger':
            return await self._merge(task_id, cwd, str(kwargs.get('session_id') or 'sid'))
        return AgentResult(success=True, output='OK')

    def _plan(self, task_id: str, cwd: Path) -> AgentResult:
        path = agent_side_artifacts(cwd).artifact_path('plan.json')
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({
            'task_id': task_id, 'title': f'Task {task_id}', 'files': sorted(self.work[task_id]),
            'analysis': 'scripted', 'prerequisites': [],
            'steps': [{'id': 'step-1', 'type': 'impl', 'description': 'do it', 'status': 'pending', 'commit': None}],
            'design_decisions': [], 'reuse': [], '_finalized_at': '2026-01-01T00:00:00+00:00',
            '_schema_version': 1,
        }, indent=2) + '\n')
        return AgentResult(success=True, output='Planned', cost_usd=0.1)

    def _report_blocking_dependency(self, cwd: Path, dependency: str) -> AgentResult:
        path = agent_side_artifacts(cwd).artifact_path('blocking_dependency.json')
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({'depends_on_task_id': dependency, 'reason': 'scripted'}) + '\n')
        # Turns enough that the workflow reads a run that worked, not a transient glitch to retry.
        return AgentResult(success=True, output='Blocked on a dependency', cost_usd=0.1, turns=10)

    async def _implement(self, task_id: str, cwd: Path) -> AgentResult:
        artifacts = agent_side_artifacts(cwd)
        pending_steps = artifacts.get_pending_steps()
        for step in pending_steps:
            sha = await commit_files(cwd, self.work[task_id], f'{task_id}: own work')
            artifacts.update_step_status(step['id'], 'done', commit=sha)
        after = self.after_work.get(task_id)
        if after is not None:
            await after(cwd)
        return AgentResult(success=True, output='Implemented', cost_usd=0.1)

    def _review(self, role: str, cwd: Path, session_id: str) -> AgentResult:
        review = {'reviewer': role, 'verdict': 'PASS', 'issues': [], 'summary': f'{role}: PASS'}
        _submit_review_verdict(agent_side_artifacts(cwd), role, session_id, role, 'PASS', [], review['summary'])
        return AgentResult(success=True, output=json.dumps(review), structured_output=review, cost_usd=0.1)

    async def _merge(self, task_id: str, cwd: Path, session_id: str) -> AgentResult:
        resolution = self.resolutions.get(task_id)
        artifacts = agent_side_artifacts(cwd)
        if resolution is None:
            _submit_merge_disposition(artifacts, 'merger', session_id, True, 'the scripted merger declines')
            return AgentResult(success=True, output='Declined', cost_usd=0.1)
        conflicted = [line for line in (await git(cwd, 'diff', '--name-only', '--diff-filter=U')).splitlines() if line]
        for path in conflicted:
            (cwd / path).write_text(resolution)
        if conflicted:
            await git(cwd, 'add', '--', *conflicted)
        _submit_merge_disposition(artifacts, 'merger', session_id, False, '')
        return AgentResult(success=True, output='Resolved', cost_usd=0.1)


@dataclass
class ScriptedTaskVerify:
    """Every task verify: the harness's task-verify dispatcher and the merge phase's own re-verify.

    Answers per task from ``script[task]`` in order, green once it runs out,
    and records ``(task, head)`` per call.
    """

    script: dict[str, list[bool]] = field(default_factory=dict)
    calls: list[tuple[str, str]] = field(default_factory=list)
    #: Called with the task id at each call, before it answers (as :attr:`ScriptedAgents.on_call`).
    on_call: Callable[[str], None] | None = None

    def count(self, task_id: str) -> int:
        return sum(1 for called, _ in self.calls if called == task_id)

    async def __call__(self, worktree: Path, *args: Any, task_id: str = '', **kwargs: Any) -> VerifyResult:
        task_id = task_id or worktree.name
        self.calls.append((task_id, await rev_parse(worktree, 'HEAD')))
        if self.on_call is not None:
            self.on_call(task_id)
        queued = self.script.get(task_id)
        passed = queued.pop(0) if queued else True
        return VerifyResult(
            passed=passed, test_output='', lint_output='', type_output='',
            summary='scripted verify passed' if passed else 'scripted verify failed',
        )


class _LaneVerifier(FakeVerifier):
    """The lane's merge verify: holds a task's first verify until the test lets it land."""

    def __init__(self) -> None:
        super().__init__()
        self.held: dict[str, asyncio.Event] = {}

    def next_script(self, task_id: str | None) -> VerifyScript:
        release = self.held.get(task_id or '')
        if release is not None and not release.is_set():
            return hangs_until(release)
        return super().next_script(task_id)


@dataclass
class BoundaryScene:
    launch: LaunchRig
    agents: ScriptedAgents
    verify: ScriptedTaskVerify
    lane_verifier: _LaneVerifier
    lane: LaneRun
    #: The harness's merge queue and in-flight registry, which its workflows submit through.
    merge_queue: asyncio.Queue
    registry: InFlightMergeRegistry
    #: The scene's lane worker; the harness hands it to its workflows only under ``lane_as_merge_worker``.
    merge_worker: MergeLane
    requests: list[MergeRequest] = field(default_factory=list)
    #: Outcomes answered, in order, to a task's next requests in place of the lane's.
    answers: dict[str, list[MergeOutcome]] = field(default_factory=dict)

    @property
    def scheduler(self) -> Scheduler:
        return self.launch.scheduler

    @property
    def store(self) -> EventStore:
        return self.launch.store

    @property
    def git_ops(self) -> GitOps:
        return self.launch.git_ops

    @property
    def escalations(self) -> EscalationQueue:
        return self.launch.escalations

    @property
    def register(self) -> AttemptRegister:
        return self.scheduler.attempts

    async def main(self) -> str:
        return await self.launch.main()

    async def tip(self, task_id: str) -> str:
        return await self.launch.tip(task_id)

    async def queue_in_lane(self, task_id: str, commits: Mapping[str, str], *, files: tuple[str, ...]) -> MergeRequest:
        """Claim *task_id* holding *files*, commit *commits* on its branch, and put its request in the lane, held."""
        row = running(task_id, *files)
        offer(self.scheduler, {**row, 'status': 'pending'}, *self.launch.queued.values())
        assignment = await self.scheduler.acquire_next()
        assert assignment is not None and assignment.task_id == task_id, assignment
        await self.launch.commit(task_id, commits)
        self.launch.queued[task_id] = row
        self.lane_verifier.held[task_id] = asyncio.Event()
        request = make_merge_request(
            task_id, f'task/{task_id}', self.git_ops.worktree_base / task_id, self.launch.harness.config,
        )
        await register_and_enqueue_merge_request(
            self.merge_queue, request, self.store, self.registry,
        )
        return request

    async def land(self, request: MergeRequest) -> MergeOutcome:
        """Let *request*'s held verify pass; its outcome once the lane answers."""
        self.lane_verifier.held[request.task_id].set()
        return await self.lane.outcome(request)

    async def land_changed(self, task_id: str, writes: Mapping[str, str], request: asyncio.Future) -> str:
        """Land *task_id*'s work changed, by hand, on a moved main, as the lane re-applies it; answer its *request*.

        Main takes an unrelated commit, then one writing *writes*; the
        merge_finalized row names that commit, as the lane writes it.  Only
        before anything has landed through the lane, whose landings leave the
        main checkout's working tree behind.
        """
        root = self.git_ops.project_root
        await commit_files(root, {f'before-{task_id.lower()}.txt': 'main moves\n'}, f'main moves before {task_id}')
        merge_sha = await commit_files(root, dict(writes), f'land task/{task_id} changed')
        self.store.emit(EventType.merge_finalized, task_id=task_id, data={
            'request_id': f'req-{task_id}', 'branch': f'task/{task_id}', 'state': 'done', 'merge_sha': merge_sha,
        })
        await self.launch.answer(request, ok=True)
        return merge_sha

    def end(self, task_id: str) -> None:
        """*task_id*'s attempt ends without landing (it was cancelled)."""
        attempt = self.register.current(task_id)
        assert attempt is not None, task_id
        self.register.end(attempt)

    def start(self, task: dict) -> asyncio.Task[TaskReport | None]:
        """Claim *task* and run its slot to its end in the background."""

        async def slot() -> TaskReport | None:
            assignment = await self.launch.claim(task)
            assert assignment is not None and assignment.task_id == task['id'], assignment
            permit = asyncio.Semaphore(1)
            await permit.acquire()
            return await self.launch.harness._run_slot(assignment, SlotLease(assignment.task_id, self.scheduler, permit))

        return asyncio.create_task(slot())

    def events(self, *types: EventType) -> list[dict]:
        """Every row of *types* (every type when none), in id order."""
        return self.store.fetch_events_after(tuple(types or EventType), 0, 100_000)

    def event_types(self, task_id: str) -> list[str]:
        return [row['event_type'] for row in self.events() if row['task_id'] == task_id]

    async def until(
        self, condition: Callable[[], bool], *, label: str, slot: asyncio.Task | None = None, within: float = 60.0,
    ) -> None:
        """Until *condition* holds; fails at once if the lane stops or *slot* ends first, and after *within* seconds."""

        def held() -> bool:
            if condition():
                return True
            for ended, what in ((slot, 'the slot'), (self.lane.task, 'the lane')):
                if ended is not None and ended.done():
                    ended.result()
                    raise AssertionError(f'{label}: {what} ended first')
            return False

        await poll_responsive(held, timeout=within, label=label, interval=0.02)


def conflict_answer(details: str) -> MergeOutcome:
    """The lane's answer to a request whose merge into main conflicts, for :attr:`BoundaryScene.answers`."""
    return MergeOutcome('conflict', conflict_details=details)


class _ResolvingSteward:
    """A steward that resolves every pending level-0 escalation of its task when it starts.

    Built as the harness's ``_make_steward`` builds a ``TaskSteward``, from
    keyword arguments; follows ``_workflow_helpers.py::_make_resolving_steward``.
    """

    def __init__(self, *, task_id: str, escalation_queue: EscalationQueue, **_kwargs: Any) -> None:
        self._task_id = task_id
        self._queue = escalation_queue
        self._channel: asyncio.Queue | None = None

    def set_outcome_channel(self, channel: asyncio.Queue) -> None:
        self._channel = channel

    def set_wip_probe(self, probe: object) -> None:
        pass

    def set_cause_resolver(self, resolver) -> None:
        pass

    async def start(self) -> None:
        for esc in self._queue.get_by_task(self._task_id, status='pending', level=0):
            self._queue.resolve(esc.id, 'Resolved by the scripted steward', resolved_by='scripted-steward')
            if self._channel is not None:
                self._channel.put_nowait(PublishedStewardOutcome(
                    esc.id, StewardResolved(resolution_text='Resolved by the scripted steward'),
                ))

    async def stop(self) -> None:
        pass


def install_resolving_steward(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every task's steward in the boundary scene resolves its pending level-0 escalations as it starts."""
    monkeypatch.setattr('orchestrator.harness.HAS_STEWARD', True)
    monkeypatch.setattr('orchestrator.harness.TaskSteward', _ResolvingSteward, raising=False)


#: How the boundary scene's paused-replay brief starts, so a test can tell which builder briefed the merger.
PAUSED_REPLAY_BRIEF = 'BRIEF FOR A PAUSED REPLAY'


async def _paused_replay_brief(conflicted_paths: Iterable[str], onto: str, task_intent: str) -> str:
    return f'{PAUSED_REPLAY_BRIEF}: {", ".join(conflicted_paths)} onto {onto}'


#: Every prompt the workflow builds through the harness's briefing, whose assembler the launch rig patches out.
_PROMPT_BUILDERS = (
    'build_amender_prompt', 'build_completion_judge_prompt', 'build_context_complete_reviewer_prompt',
    'build_merger_prompt', 'build_replan_prompt', 'build_resume_prompt', 'build_reviewer_prompt',
    'build_revalidation_prompt',
)


@contextlib.asynccontextmanager
async def boundary_scene(
    schedulers: Schedulers, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, settle_poll_secs: float = 0.05,
    lane_as_merge_worker: bool = False,
) -> AsyncIterator[BoundaryScene]:
    """The boundary scene (module docstring), its lane running for the body of the block.

    With *lane_as_merge_worker* the harness hands the scene's lane to its
    workflows as their merge worker, as production's Harness.run does; by
    default their merge worker is None, as every earlier boundary test had it.
    """
    launch = await build_launch_rig(schedulers, tmp_path, monkeypatch, settle_poll_secs=settle_poll_secs)
    # As this repo's own root .gitignore does: what a workflow leaves under
    # <worktree>/.task is never committed (GitOps.commit relies on it).
    await commit_files(launch.git_ops.project_root, {'.gitignore': '.task/\n'}, 'ignore .task/')
    agents = ScriptedAgents()
    verify = ScriptedTaskVerify()
    monkeypatch.setattr('orchestrator.workflow.invoke_with_cap_retry', agents)
    monkeypatch.setattr('orchestrator.workflow.run_scoped_verification', verify)
    # A scripted red is the task's own: main is never probed for it.
    monkeypatch.setattr(
        'orchestrator.workflow.verify_failure_is_preexisting_on_main', AsyncMock(return_value=(False, '')),
    )
    monkeypatch.setattr(launch.harness, '_task_verify_dispatcher', verify)
    # As start-up wires it, so a resolution wakes the workflow waiting on it.
    launch.escalations.set_resolve_callback(launch.harness._on_escalation_resolved)
    for build in _PROMPT_BUILDERS:
        setattr(launch.harness.briefing, build, AsyncMock(return_value='Do the task.'))
    launch.harness.briefing.build_paused_replay_prompt = AsyncMock(side_effect=_paused_replay_brief)
    requests: list[MergeRequest] = []
    answers: dict[str, list[MergeOutcome]] = {}
    queue = launch.harness._merge_queue
    put = queue.put_nowait

    def recording_put(item: Any) -> None:
        if isinstance(item, MergeRequest):
            requests.append(item)
            if answers.get(item.task_id):
                item.result.set_result(answers[item.task_id].pop(0))
                return
        put(item)

    monkeypatch.setattr(queue, 'put_nowait', recording_put)
    lane_verifier = _LaneVerifier()
    lane = make_lane(
        launch.git_ops, queue, verifier=lane_verifier,
        escalation_queue=launch.escalations, event_store=launch.store,
    )
    if lane_as_merge_worker:
        monkeypatch.setattr(launch.harness, '_merge_worker', lane)
    async with running_lane(lane) as run:
        yield BoundaryScene(
            launch=launch, agents=agents, verify=verify, lane_verifier=lane_verifier, lane=run,
            merge_queue=queue, registry=launch.harness._merge_inflight_registry, merge_worker=lane,
            requests=requests, answers=answers,
        )


__all__ = [
    'AgentCall',
    'BoundaryScene',
    'N',
    'N_BRANCH',
    'N_FILE',
    'PAUSED_REPLAY_BRIEF',
    'ScriptedAgents',
    'ScriptedMerger',
    'ScriptedTaskVerify',
    'ScriptedVerify',
    'SettleScene',
    'Settling',
    'VirtualClock',
    'VirtualWait',
    'boundary_scene',
    'build_settle_scene',
    'conflict_answer',
    'install_resolving_steward',
    'key_of',
    'own_file',
    'restart_settle_scene',
    'settle_until',
]
