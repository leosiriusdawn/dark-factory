"""The launch of a start on queued work: the six steps of plans/start-on-queued-work-prd.md section 5.5.

The claim decided which sealed attempts a task is built on
(``TaskAssignment.built_on``).  :class:`QueuedWorkLaunch` turns that decision
into a branch: it reads each built-on tip and checks it is settled, builds a
base from main and those tips, tries the task's own commits on it, creates the
worktree on the base at the workflow's one ``create_worktree`` call site, and
reads back what the ledger recorded.  Any step that fails abandons the start
with :class:`QueuedWorkStartAbandoned` before the first agent runs.  A
``replay_conflicts`` refusal is first reported to the scheduler, which probes
the task's own commits on main alone before the abandon (PRD 5.5).

Ports are narrow protocols: this module never imports the harness, the
workflow or the scheduler.
"""

from __future__ import annotations

import logging
import math
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any, NoReturn, Protocol, TypeVar

from shared.early_start_mark import EARLY_START_METADATA_KEY, early_start_mark
from shared.git_async import run_git
from shared.git_worktree_list import parse_worktree_list
from shared.task_metadata_wire import MetadataMode

from orchestrator.attempt_register import AttemptId, AttemptState, AttemptView
from orchestrator.branch_stack import (
    BaseEdge,
    RestackConflict,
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
from orchestrator.git_ops import StackRecordUnconfirmed
from orchestrator.lock_table import Edge
from orchestrator.ref_ledger import GitRunner
from orchestrator.stack_base_builder import (
    BaseRefusal,
    BaseRefusalReason,
    BaseTip,
    BuiltBase,
    build_base,
)
from orchestrator.task_write import MetadataWriteFailed

logger = logging.getLogger(__name__)

_Worktree = TypeVar('_Worktree')

__all__ = [
    'LaunchRefusal',
    'QueuedWorkLaunch',
    'QueuedWorkStart',
    'QueuedWorkStartAbandoned',
    'first_enqueued_at',
    'launch_for',
]


class LaunchScheduler(Protocol):
    @property
    def attempts(self) -> AttemptView: ...

    async def get_task(self, task_id: str) -> dict | None: ...

    async def update_task(
        self, task_id: str, metadata: str | dict, *, metadata_mode: MetadataMode,
    ) -> None: ...

    def note_queued_work_launched(self) -> None: ...

    def remember_start_refusal(
        self, task_id: str, attempts: frozenset[AttemptId], reason: StrEnum, *, retry_after_secs: float | None,
    ) -> None: ...

    def note_queued_work_fault(self, task_id: str, reason: StrEnum) -> None: ...

    def note_uncounted_requeue(self, task_id: str) -> None: ...

    async def note_replay_conflict(self, task_id: str) -> None: ...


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


class LaunchRefusal(StrEnum):
    NOT_SEALED = 'not_sealed'
    TIP_UNREADABLE = 'tip_unreadable'
    WORKTREE_DIRTY = 'worktree_dirty'
    TIPS_DO_NOT_MERGE = 'tips_do_not_merge'
    REPLAY_CONFLICTS = 'replay_conflicts'
    GIT_FAILED = 'git_failed'
    LEDGER_FAILED = 'ledger_failed'


class RefusalMemory(StrEnum):
    """How long a refusal keeps the same start from being tried again (PRD 5.5)."""

    #: Until an attempt it was built on changes state.
    CONTENT = 'content'
    #: Until then, or until ``early_start.settle_poll_secs`` has passed.
    TRANSIENT = 'transient'
    #: Not at all: the claim no longer offers the same start.
    NONE = 'none'


@dataclass(frozen=True)
class RefusalPolicy:
    memory: RefusalMemory
    #: A start that should not have failed; enough in a row pause the feature (PRD 5.4).
    fault: bool


_POLICY: Mapping[LaunchRefusal, RefusalPolicy] = {
    LaunchRefusal.NOT_SEALED: RefusalPolicy(RefusalMemory.NONE, fault=False),
    LaunchRefusal.TIP_UNREADABLE: RefusalPolicy(RefusalMemory.TRANSIENT, fault=True),
    LaunchRefusal.WORKTREE_DIRTY: RefusalPolicy(RefusalMemory.TRANSIENT, fault=False),
    LaunchRefusal.TIPS_DO_NOT_MERGE: RefusalPolicy(RefusalMemory.CONTENT, fault=False),
    LaunchRefusal.REPLAY_CONFLICTS: RefusalPolicy(RefusalMemory.CONTENT, fault=False),
    LaunchRefusal.GIT_FAILED: RefusalPolicy(RefusalMemory.TRANSIENT, fault=True),
    LaunchRefusal.LEDGER_FAILED: RefusalPolicy(RefusalMemory.TRANSIENT, fault=True),
}

_REFUSAL_OF_BASE: Mapping[BaseRefusalReason, LaunchRefusal] = {
    BaseRefusalReason.TIPS_DO_NOT_MERGE: LaunchRefusal.TIPS_DO_NOT_MERGE,
    BaseRefusalReason.GIT_FAILED: LaunchRefusal.GIT_FAILED,
    BaseRefusalReason.EDGES_UNRECORDED: LaunchRefusal.LEDGER_FAILED,
}


class BranchNotPutBack(RuntimeError):
    """A launch abandoned after its worktree was made could not move the branch back off the base."""

    def __init__(self, full_branch: str, tip: str, detail: str) -> None:
        super().__init__(
            f'{full_branch} stays on a base its stack-base record does not name; moving it back to '
            f'{tip} failed: {detail}',
        )


@dataclass(frozen=True)
class _PreparedBase:
    """Steps 1-4's result: the *target* to stack on, the *main* it was built from, its *edges*, and the branch's tip before the launch."""

    target: StackTarget
    main: str
    edges: tuple[BaseEdge, ...]
    branch_tip: str | None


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


def _finite_epoch(stamp: object) -> float | None:
    if isinstance(stamp, bool) or not isinstance(stamp, (str, int, float)):
        return None
    try:
        epoch = float(stamp)
    except ValueError:
        return None
    return epoch if math.isfinite(epoch) else None


def first_enqueued_at(task_id: str, task: Mapping[str, Any] | None, now: float) -> float:
    """When *task_id* first entered the merge queue, as TaskWorkflow._stamp_first_merge_enqueue stamps it; *now* when unknown.

    The ledger's ``merge_first_enqueued_at`` is read first, then the legacy
    top-level key.  Every unstamped tip of one launch gets the same *now*, so
    they sort last among the tips and then by id.
    """
    metadata = (task or {}).get('metadata')
    if isinstance(metadata, Mapping):
        ledger = metadata.get('retry_ledger')
        stamps = (
            ledger.get('merge_first_enqueued_at') if isinstance(ledger, Mapping) else None,
            metadata.get('merge_first_enqueued_at'),
        )
        for stamp in stamps:
            if (epoch := _finite_epoch(stamp)) is not None:
                return epoch
    logger.debug('Task %s: no first-enqueue time is stamped; its tip sorts as enqueued now', task_id)
    return now


def _worktrees_by_branch(porcelain: str) -> dict[str, Path]:
    """``git worktree list --porcelain``'s attached worktrees, by the full ref each has checked out (its HEAD is that ref's tip).

    A ``prunable`` worktree's directory is gone, so it holds no branch.
    """
    return {
        entry.branch: entry.path
        for entry in parse_worktree_list(porcelain)
        if entry.branch is not None and not entry.prunable
    }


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
        wall_clock: Callable[[], float],
    ) -> None:
        self._task_id = assignment_task_id
        self._built_on = built_on
        self._scheduler = scheduler
        self._git_ops = git_ops
        self._events = event_store
        self._config = config
        self._run = run
        self._wall_clock = wall_clock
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
        prepared = await self._prepare_base()
        target, edges = prepared.target, prepared.edges
        try:
            info = await create(target)
        except StackRecordUnconfirmed as exc:
            await self._put_branch_back(prepared.branch_tip or prepared.main)
            self._abandon(LaunchRefusal.LEDGER_FAILED, edges, str(exc))
        except RestackConflict as exc:
            await self._abandon_replay_conflict(edges, str(exc))
        started = QueuedWorkStart(self._task_id, target.commit, prepared.main, edges)
        await self._confirm_recorded(started)
        await self._announce(started)
        self.started = started
        return info

    async def _prepare_base(self) -> _PreparedBase:
        """Steps 1-4; git that cannot run abandons."""
        try:
            tips = await self._read_tips()
            built = await self._build(tips)
            target = StackTarget(f'{self._full_branch}+queued-work', built.commit)
            edges = tuple(tip.edge for tip in built.tips)
            branch_tip = await self._try_own_commits(target, edges)
            return _PreparedBase(target, built.main, edges, branch_tip)
        except OSError as exc:
            self._abandon(LaunchRefusal.GIT_FAILED, (), f'git could not run: {exc}')

    async def _read_tips(self) -> tuple[BaseTip, ...]:
        """Step 1: each built-on tip, settled in any worktree that holds it, of a sealed attempt."""
        for edge in self._built_on:
            self._require_sealed(edge, ())
        rc, porcelain, err = await self._run(['git', 'worktree', 'list', '--porcelain'], cwd=self._repo)
        if rc != 0:
            self._abandon(LaunchRefusal.GIT_FAILED, (), f'git worktree list: {err.strip() or rc}')
        worktrees = _worktrees_by_branch(porcelain)
        now = self._wall_clock()
        tips: list[BaseTip] = []
        for edge in self._built_on:
            task = edge.built_on.task_id
            tip = await self._git_ops.resolve_branch_sha(f'{self._prefix}{task}')
            if tip is None:
                self._abandon(LaunchRefusal.TIP_UNREADABLE, (), f'{self._prefix}{task} does not resolve')
            base_edge = _base_edge(edge, tip)
            await self._require_settled(base_edge, worktrees.get(f'refs/heads/{self._prefix}{task}'))
            self._require_sealed(edge, (base_edge,))
            tips.append(BaseTip(base_edge, first_enqueued_at(task, await self._scheduler.get_task(task), now)))
        return tuple(tips)

    def _require_sealed(self, edge: Edge, tips: tuple[BaseEdge, ...]) -> None:
        if self._scheduler.attempts.state(edge.built_on) is not AttemptState.SEALED:
            self._abandon(LaunchRefusal.NOT_SEALED, tips, f'task {edge.built_on.task_id} is no longer sealed')

    async def _require_settled(self, edge: BaseEdge, worktree: Path | None) -> None:
        """A worktree that has the tip's branch checked out holds no uncommitted change to tracked files."""
        if worktree is None:
            return
        rc, out, err = await self._run(['git', 'status', '--porcelain', '--untracked-files=no'], cwd=worktree)
        if rc != 0:
            self._abandon(LaunchRefusal.GIT_FAILED, (edge,), f'git status in {worktree}: {err.strip() or rc}')
        if out.strip():
            self._abandon(LaunchRefusal.WORKTREE_DIRTY, (edge,), f'{worktree} has uncommitted changes')

    async def _build(self, tips: tuple[BaseTip, ...]) -> BuiltBase:
        """Steps 2 and 3: the base, whose edges build_base has read back."""
        built = await build_base(self._run, self._repo, main=self._git_ops.config.main_branch, tips=tips)
        if isinstance(built, BaseRefusal):
            self._abandon(_REFUSAL_OF_BASE[built.reason], tuple(tip.edge for tip in built.tips), built.detail)
        return built

    async def _try_own_commits(self, target: StackTarget, edges: tuple[BaseEdge, ...]) -> str | None:
        """Step 4: a task that already has a stacked branch must replay onto the base cleanly; the branch's tip, None with no branch."""
        branch_tip = await self._git_ops.resolve_branch_sha(self._full_branch)
        if branch_tip is None:
            return None
        record = await self._git_ops.stack_base_read(self._full_branch)
        if record.state is StackRecordState.ABSENT:
            return branch_tip
        trial = await self._git_ops.restack_trial(self._full_branch, target)
        if trial.outcome is not RestackTrialOutcome.CLEAN:
            conflicts = ', '.join(trial.conflicted_paths)
            detail = trial.detail or f'{self._full_branch} conflicts with the base in {conflicts}'
            if trial.outcome is RestackTrialOutcome.CONFLICT:
                await self._abandon_replay_conflict(edges, detail)
            self._abandon(LaunchRefusal.GIT_FAILED, edges, detail)
        return branch_tip

    async def _put_branch_back(self, tip: str) -> None:
        """Move the branch back to *tip*, where it was before the launch, or to main when it had none.

        A branch left on a base its record does not name would hand the
        built-on work, unrecorded, to the task's next start.  A local change
        the move would overwrite stops it (``reset --keep``), and so does any
        git failure: :class:`BranchNotPutBack` then blocks the task.
        """
        rc, porcelain, err = await self._run(['git', 'worktree', 'list', '--porcelain'], cwd=self._repo)
        if rc == 0:
            worktree = _worktrees_by_branch(porcelain).get(f'refs/heads/{self._full_branch}')
            rc, _, err = await (
                self._run(['git', 'reset', '--keep', tip], cwd=worktree) if worktree is not None
                else self._run(['git', 'branch', '--force', self._full_branch, tip], cwd=self._repo)
            )
        if rc != 0:
            raise BranchNotPutBack(self._full_branch, tip, err.strip() or f'exit {rc}')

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
            await self._scheduler.update_task(
                self._task_id,
                {EARLY_START_METADATA_KEY: early_start_mark()},
                metadata_mode='merge',
            )
        except MetadataWriteFailed as exc:
            logger.warning('Task %s: the early-start mark did not land: %s', self._task_id, exc)
        except Exception:
            logger.exception('Task %s: writing the early-start mark failed', self._task_id)
        self._scheduler.note_queued_work_launched()
        if self._events is not None:
            self._events.emit(EventType.early_start_dispatched, task_id=self._task_id, data=started.event_data())

    async def _abandon_replay_conflict(self, tips: tuple[BaseEdge, ...], detail: str) -> NoReturn:
        """Let the scheduler probe the own commits on main alone, then abandon as replay_conflicts."""
        await self._scheduler.note_replay_conflict(self._task_id)
        self._abandon(LaunchRefusal.REPLAY_CONFLICTS, tips, detail)

    def _abandon(self, refusal: LaunchRefusal, tips: tuple[BaseEdge, ...], detail: str) -> NoReturn:
        """Tell the scheduler as the refusal's policy says, report it, and stop the start (PRD 5.5)."""
        policy = _POLICY[refusal]
        if policy.memory is not RefusalMemory.NONE:
            self._scheduler.remember_start_refusal(
                self._task_id,
                frozenset(edge.built_on for edge in self._built_on),
                refusal,
                retry_after_secs=(
                    None if policy.memory is RefusalMemory.CONTENT
                    else self._config.early_start.settle_poll_secs
                ),
            )
        if policy.fault:
            self._scheduler.note_queued_work_fault(self._task_id, refusal)
        self._scheduler.note_uncounted_requeue(self._task_id)
        logger.warning('Task %s: start on queued work abandoned, %s: %s', self._task_id, refusal.value, detail)
        if self._events is not None:
            self._events.emit(
                EventType.early_start_base_refused,
                task_id=self._task_id,
                data={'reason': refusal.value, 'tips': _edge_rows(tips), 'detail': detail},
            )
        raise QueuedWorkStartAbandoned(refusal, tips, detail)


def launch_for(
    assignment: ClaimedStart,
    *,
    scheduler: LaunchScheduler,
    git_ops: LaunchGit,
    event_store: LaunchEvents | None,
    config: OrchestratorConfig,
    run: GitRunner = _run_git,
    wall_clock: Callable[[], float] = time.time,
) -> QueuedWorkLaunch | None:
    """The launch of *assignment*'s start on queued work; None for an ordinary start.

    *wall_clock* is epoch seconds, the clock the merge queue's first-enqueue stamps are on.
    """
    if not assignment.built_on:
        return None
    return QueuedWorkLaunch(
        assignment.task_id, assignment.built_on,
        scheduler=scheduler, git_ops=git_ops, event_store=event_store, config=config, run=run,
        wall_clock=wall_clock,
    )
