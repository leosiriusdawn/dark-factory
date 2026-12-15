"""The launch of a start on queued work: the six steps of plans/start-on-queued-work-prd.md section 5.5.

The claim decided which sealed attempts a task is built on
(``TaskAssignment.built_on``).  :class:`QueuedWorkLaunch` turns that decision
into a branch: it reads each built-on tip and checks it is settled, builds a
base from main and those tips, tries the task's own commits on it, creates the
worktree on the base at the workflow's one ``create_worktree`` call site, and
reads back what the ledger recorded.  Any step that fails abandons the start
with :class:`QueuedWorkStartAbandoned` before the first agent runs.

Ports are narrow protocols: this module never imports the harness, the
workflow or the scheduler.
"""

from __future__ import annotations

import logging
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, NoReturn, Protocol, TypeVar

from shared.early_start_mark import EARLY_START_METADATA_KEY, early_start_mark
from shared.git_async import run_git
from shared.task_metadata import RetryLedger

from orchestrator.attempt_register import AttemptState, AttemptView
from orchestrator.branch_stack import (
    BaseEdge,
    RestackTrial,
    RestackTrialOutcome,
    StackBaseLedger,
    StackBaseRead,
    StackRecordState,
    StackTarget,
)
from orchestrator.branch_stack import EdgeKind as BaseEdgeKind
from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventType
from orchestrator.lock_table import Edge
from orchestrator.ref_ledger import GitRunner
from orchestrator.stack_base_builder import BaseRefusal, BaseTip, BuiltBase, build_base

logger = logging.getLogger(__name__)

_Worktree = TypeVar('_Worktree')

__all__ = [
    'LaunchRefusal',
    'MergeRequestAttempts',
    'QueuedWorkLaunch',
    'QueuedWorkStart',
    'QueuedWorkStartAbandoned',
    'launch_for',
]


class LaunchScheduler(Protocol):
    @property
    def attempts(self) -> AttemptView: ...

    async def get_task(self, task_id: str) -> dict | None: ...

    async def update_task(self, task_id: str, metadata: str | dict) -> bool: ...

    def note_queued_work_launched(self) -> None: ...


class LaunchGit(Protocol):
    config: GitConfig
    project_root: Path

    async def resolve_branch_sha(self, branch_name: str) -> str | None: ...

    async def stack_base_read(self, full_branch: str) -> StackBaseRead: ...

    async def restack_trial(self, full_branch: str, target: StackTarget) -> RestackTrial: ...


class LaunchEvents(Protocol):
    def emit(self, event_type: EventType, *, task_id: str | None = ..., data: dict | None = ...) -> Any: ...


class ClaimedStart(Protocol):
    @property
    def task_id(self) -> str: ...

    @property
    def built_on(self) -> tuple[Edge, ...]: ...


class MergeRequestListener(Protocol):
    def merge_request_opened(self, task_id: str) -> None: ...

    def merge_request_closed(self, task_id: str) -> None: ...


@dataclass(frozen=True)
class MergeRequestAttempts:
    """An in-flight merge registry observer that tells the scheduler current at call time (PRD 5.2)."""

    scheduler: Callable[[], MergeRequestListener]

    def entry_opened(self, task_id: str) -> None:
        self.scheduler().merge_request_opened(task_id)

    def entry_closed(self, task_id: str) -> None:
        self.scheduler().merge_request_closed(task_id)


class LaunchRefusal(StrEnum):
    NOT_SEALED = 'not_sealed'
    TIP_UNREADABLE = 'tip_unreadable'
    WORKTREE_DIRTY = 'worktree_dirty'
    TIPS_DO_NOT_MERGE = 'tips_do_not_merge'
    REPLAY_CONFLICTS = 'replay_conflicts'
    GIT_FAILED = 'git_failed'
    LEDGER_FAILED = 'ledger_failed'


class QueuedWorkStartAbandoned(Exception):
    """The start on queued work was abandoned before its first agent ran."""

    def __init__(self, refusal: LaunchRefusal, tips: tuple[BaseEdge, ...], detail: str) -> None:
        super().__init__(f'{refusal.value}: {detail}')
        self.refusal = refusal
        self.tips = tips
        self.detail = detail


def _edge_rows(edges: tuple[BaseEdge, ...]) -> list[dict[str, str]]:
    return [{'task_id': edge.task, 'kind': edge.kind.value, 'tip': edge.tip} for edge in edges]


@dataclass(frozen=True)
class QueuedWorkStart:
    """Task *task_id* started on *base*, built from *main* and *tips* in merge order."""

    task_id: str
    base: str
    main: str
    tips: tuple[BaseEdge, ...]

    def event_data(self) -> dict[str, Any]:
        return {'base': self.base, 'main': self.main, 'edges': _edge_rows(self.tips)}

    def brief(self) -> str:
        """The prompt section that tells every agent of this dispatch what its branch is built on."""
        bullets = '\n'.join(f'- task {edge.task} ({edge.kind.value}) at {edge.tip[:12]}' for edge in self.tips)
        return (
            '## Unmerged work under this branch\n\n'
            f'This branch starts on base {self.base}, built from main at {self.main} and the tips of '
            'work that is queued to merge but not merged yet:\n\n'
            f'{bullets}\n\n'
            f'`git log --oneline {self.main}..{self.base}` lists that work. '
            'A failure in code you did not change may belong to that work: report it with '
            'escalate_blocker, and do not repair it.'
        )


async def _run_git(cmd: list[str], cwd: Path | None = None) -> tuple[int, str, str]:
    result = await run_git(cmd, cwd=cwd)
    return result.returncode, result.stdout, result.stderr


def _base_edge(edge: Edge, tip: str) -> BaseEdge:
    return BaseEdge(edge.built_on.task_id, tip, BaseEdgeKind(edge.kind.value))


def _first_enqueued_at(task: Mapping[str, Any] | None) -> float:
    """When the task first entered the merge queue, from its retry ledger; now when unknown."""
    raw = ((task or {}).get('metadata') or {}).get('retry_ledger')
    if isinstance(raw, Mapping):
        try:
            stamp = RetryLedger(**raw).merge_first_enqueued_at
            if stamp is not None:
                return float(stamp)
        except (TypeError, ValueError):
            pass
    return time.time()


@dataclass(frozen=True)
class _HeldWorktree:
    path: Path
    head: str


def _worktrees_by_branch(porcelain: str) -> dict[str, _HeldWorktree]:
    """``git worktree list --porcelain``'s attached worktrees, by full ref."""
    held: dict[str, _HeldWorktree] = {}
    for block in porcelain.strip().split('\n\n'):
        fields = dict(line.split(' ', 1) for line in block.splitlines() if ' ' in line)
        if 'branch' in fields and 'worktree' in fields and 'HEAD' in fields:
            held[fields['branch']] = _HeldWorktree(Path(fields['worktree']), fields['HEAD'])
    return held


class QueuedWorkLaunch:
    """The launch of one start on queued work; ``started`` is set once its worktree is made."""

    def __init__(
        self,
        assignment_task_id: str,
        built_on: tuple[Edge, ...],
        *,
        scheduler: LaunchScheduler,
        git_ops: LaunchGit,
        event_store: LaunchEvents | None,
        config: OrchestratorConfig,
        run: GitRunner,
    ) -> None:
        self._task_id = assignment_task_id
        self._built_on = built_on
        self._scheduler = scheduler
        self._git_ops = git_ops
        self._events = event_store
        self._config = config
        self._run = run
        self.started: QueuedWorkStart | None = None

    @property
    def _prefix(self) -> str:
        return self._git_ops.config.branch_prefix

    @property
    def _full_branch(self) -> str:
        return f'{self._prefix}{self._task_id}'

    @property
    def _repo(self) -> Path:
        return self._git_ops.project_root

    async def make_worktree(self, create: Callable[[StackTarget], Awaitable[_Worktree]]) -> _Worktree:
        tips = await self._read_tips()
        built = await self._build(tips)
        target = StackTarget(f'{self._full_branch}+queued-work', built.commit)
        await self._try_own_commits(target, built)
        info = await create(target)
        started = QueuedWorkStart(
            self._task_id, built.commit, built.main, tuple(tip.edge for tip in built.tips),
        )
        await self._confirm_recorded(started)
        await self._announce(started)
        self.started = started
        return info

    async def _read_tips(self) -> tuple[BaseTip, ...]:
        """Step 1: each built-on tip, settled in any worktree that holds it, of a sealed attempt."""
        rc, porcelain, err = await self._run(['git', 'worktree', 'list', '--porcelain'], cwd=self._repo)
        if rc != 0:
            self._abandon(LaunchRefusal.GIT_FAILED, (), f'git worktree list: {err.strip() or rc}')
        worktrees = _worktrees_by_branch(porcelain)
        tips: list[BaseTip] = []
        for edge in self._built_on:
            task = edge.built_on.task_id
            tip = await self._git_ops.resolve_branch_sha(f'{self._prefix}{task}')
            if tip is None:
                self._abandon(LaunchRefusal.TIP_UNREADABLE, (), f'{self._prefix}{task} does not resolve')
            base_edge = _base_edge(edge, tip)
            await self._require_settled(base_edge, worktrees.get(f'refs/heads/{self._prefix}{task}'))
            if self._scheduler.attempts.state(edge.built_on) is not AttemptState.SEALED:
                self._abandon(LaunchRefusal.NOT_SEALED, (base_edge,), f'task {task} is no longer sealed')
            tips.append(BaseTip(base_edge, _first_enqueued_at(await self._scheduler.get_task(task))))
        return tuple(tips)

    async def _require_settled(self, edge: BaseEdge, held: _HeldWorktree | None) -> None:
        if held is None:
            return
        if held.head != edge.tip:
            self._abandon(
                LaunchRefusal.WORKTREE_DIRTY, (edge,), f'{held.path} is at {held.head[:12]}, not the tip',
            )
        rc, out, err = await self._run(
            ['git', 'status', '--porcelain', '--untracked-files=no'], cwd=held.path,
        )
        if rc != 0:
            self._abandon(LaunchRefusal.GIT_FAILED, (edge,), f'git status in {held.path}: {err.strip() or rc}')
        if out.strip():
            self._abandon(LaunchRefusal.WORKTREE_DIRTY, (edge,), f'{held.path} has uncommitted changes')

    async def _build(self, tips: tuple[BaseTip, ...]) -> BuiltBase:
        """Steps 2 and 3: the base, whose edges build_base has read back."""
        built = await build_base(self._run, self._repo, main=self._git_ops.config.main_branch, tips=tips)
        if isinstance(built, BaseRefusal):
            self._abandon(LaunchRefusal.GIT_FAILED, tuple(tip.edge for tip in built.tips), built.detail)
        return built

    async def _try_own_commits(self, target: StackTarget, built: BuiltBase) -> None:
        """Step 4: a task that already has a stacked branch must replay onto the base cleanly."""
        if await self._git_ops.resolve_branch_sha(self._full_branch) is None:
            return
        record = await self._git_ops.stack_base_read(self._full_branch)
        if record.state is StackRecordState.ABSENT:
            return
        trial = await self._git_ops.restack_trial(self._full_branch, target)
        if trial.outcome is not RestackTrialOutcome.CLEAN:
            self._abandon(
                LaunchRefusal.REPLAY_CONFLICTS, tuple(tip.edge for tip in built.tips), trial.detail,
            )

    async def _confirm_recorded(self, started: QueuedWorkStart) -> None:
        """Step 6: the branch's record names the base, and the base's edges are the claim's."""
        record = await self._git_ops.stack_base_read(self._full_branch)
        edges = await StackBaseLedger(self._repo, self._run).edges_of(started.base)
        if not record.names(started.base) or not edges.names(started.tips):
            self._abandon(
                LaunchRefusal.LEDGER_FAILED, started.tips,
                f'{self._full_branch} reads {record.state} {record.base}; '
                f'the edges of {started.base} read {edges.state}',
            )

    async def _announce(self, started: QueuedWorkStart) -> None:
        try:
            written = await self._scheduler.update_task(
                self._task_id, {EARLY_START_METADATA_KEY: early_start_mark()},
            )
        except Exception:
            logger.exception('Task %s: writing the early-start mark failed', self._task_id)
        else:
            if not written:
                logger.warning('Task %s: the early-start mark was not written', self._task_id)
        self._scheduler.note_queued_work_launched()
        if self._events is not None:
            self._events.emit(EventType.early_start_dispatched, task_id=self._task_id, data=started.event_data())

    def _abandon(self, refusal: LaunchRefusal, tips: tuple[BaseEdge, ...], detail: str) -> NoReturn:
        raise QueuedWorkStartAbandoned(refusal, tips, detail)


def launch_for(
    assignment: ClaimedStart,
    *,
    scheduler: LaunchScheduler,
    git_ops: LaunchGit,
    event_store: LaunchEvents | None,
    config: OrchestratorConfig,
    run: GitRunner = _run_git,
) -> QueuedWorkLaunch | None:
    """The launch of *assignment*'s start on queued work; None for an ordinary start."""
    if not assignment.built_on:
        return None
    return QueuedWorkLaunch(
        assignment.task_id, assignment.built_on,
        scheduler=scheduler, git_ops=git_ops, event_store=event_store, config=config, run=run,
    )
