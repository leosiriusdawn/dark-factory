"""Scenes for the settle at merge entry (task 12590; plans/start-on-queued-work-prd.md section 5.6).

Shared by test_queued_work_settle.py and test_workflow_settle_on_queued_work.py,
because a test file never imports another test file.  Builders and recording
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
from collections.abc import Awaitable, Iterable
from dataclasses import dataclass, field
from pathlib import Path

import pytest
from _queued_work_rig import Rig, build_rig, rig_config
from _stacked_repo import add_worktree, commit_files, git, make_repo, rev_parse
from escalation.queue import EscalationQueue

from orchestrator.attempt_register import AttemptId, AttemptRegister
from orchestrator.branch_stack import BaseEdge, StackBaseLedger, StackTarget
from orchestrator.branch_stack import EdgeKind as BaseEdgeKind
from orchestrator.config import EarlyStartConfig, OrchestratorConfig
from orchestrator.dispatch_base import MergerDisposition
from orchestrator.event_store import EventStore, EventType
from orchestrator.git_ops import GitOps, _run
from orchestrator.lock_table import EdgeKind
from orchestrator.own_work_replay import OwnWorkReplay
from orchestrator.stack_base_builder import BaseTip, BuiltBase, build_base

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
        self.store.emit(
            EventType.merge_finalized, task_id=task_id,
            data={
                'request_id': f'req-{task_id}', 'branch': f'task/{task_id}', 'state': state,
                'merge_sha': merge_sha if state == 'done' else None,
            },
        )
        return merge_sha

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


async def build_settle_scene(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    built_on: Iterable[tuple[str, EdgeKind]] = (('S', EdgeKind.LOCK),),
    early_start: EarlyStartConfig | None = None,
) -> SettleScene:
    """The module scene (module docstring): N built on each of *built_on*, sealed in that order."""
    predecessors = tuple(built_on)
    git_ops = await make_repo(tmp_path / 'repo')
    config = rig_config(git_ops.project_root, early_start=early_start or EarlyStartConfig(enabled=True))
    clock = VirtualClock()
    rig = build_rig(
        tmp_path, monkeypatch, config=config, time_source=clock, escalations=tmp_path / 'escalations',
    )
    queue = rig.scheduler.escalation_queue
    assert isinstance(queue, EscalationQueue)

    tips: list[BaseTip] = []
    for order, (task_id, kind) in enumerate(predecessors):
        worktree = await add_worktree(git_ops, task_id, 'main')
        tip = await commit_files(worktree, {own_file(task_id): f'{task_id}\n'}, f'{task_id}: own work')
        rig.sealed(task_id, key_of(task_id))
        tips.append(BaseTip(BaseEdge(task_id, tip, BaseEdgeKind(kind.value)), float(order)))
    n_keys = [key_of(task_id) for task_id, kind in predecessors if kind is EdgeKind.LOCK]
    rig.claim(N)
    n_edges = [
        edge
        for kind in (EdgeKind.LOCK, EdgeKind.DEPENDENCY)
        for edge in rig.edges(N, *(task_id for task_id, edge_kind in predecessors if edge_kind is kind), kind=kind)
    ]
    assert rig.scheduler.lock_table.try_acquire(N, [*n_keys, 'n.py'], edges=n_edges), n_edges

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


__all__ = [
    'N',
    'N_BRANCH',
    'N_FILE',
    'ScriptedMerger',
    'ScriptedVerify',
    'SettleScene',
    'VirtualClock',
    'VirtualWait',
    'build_settle_scene',
    'key_of',
    'own_file',
]
