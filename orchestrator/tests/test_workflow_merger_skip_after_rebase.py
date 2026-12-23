"""The merger is skipped when the pre-merger rebase already cleared the conflict (task 10465, Part B).

``TaskWorkflow._resolve_and_resubmit`` rebases the task branch onto main before
it starts the merger.  When that rebase succeeds and moves HEAD, the lane's
conflict is gone, so the workflow resubmits without a merger run and records
one ``merger_skipped_after_rebase`` row.  Skips never chain: a conflict on the
resubmit that follows a skip always runs the merger.  A conflicting rebase, a
no-op rebase and a rebase the settle withholds all run the merger as before.

Every test drives the real ``_resolve_and_resubmit`` over a real repo with a
real GitOps, so the real ``rebase_onto_main`` and ``_whole_branch_rebase_withheld``
run.  Only the merger agent (``_invoke``) and the merge lane are stand-ins.
"""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from _orch_helpers import git_env_with_ceiling, wait_responsive
from _scene_git import commit, git_async
from _workflow_merge_scene import FULL_BRANCH, TASK, scene_workflow, spec_config, task_repo
from shared.cli_result import AgentResult

from orchestrator.artifacts import TaskArtifacts
from orchestrator.branch_stack import StackBaseLedger
from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps
from orchestrator.mcp.verdict_tools import _envelope
from orchestrator.merge_lane.types import InFlightMergeRegistry, MergeOutcome, MergeRequest
from orchestrator.workflow import TaskWorkflow
from orchestrator.workflow_types import WorkflowOutcome

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

SKIP_EVENT = 'merger_skipped_after_rebase'  # a string, so this file imports at base


# ---------------------------------------------------------------------------
# Real-git helpers
# ---------------------------------------------------------------------------


async def _runner(args: list[str], *, cwd: Path) -> tuple[int, str, str]:
    """A GitRunner: ``(args, *, cwd) -> (rc, stdout, stderr)``, for StackBaseLedger."""
    proc = await asyncio.create_subprocess_exec(
        *args, cwd=cwd, env=git_env_with_ceiling(cwd),
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    out, err = await proc.communicate()
    return proc.returncode or 0, out.decode(), err.decode()


def _commit_file(root: Path, name: str, content: str | None = None) -> str:
    return commit(root, f'edit {name}', {name: content if content is not None else f'{name}\n'})


async def _parent(cwd: Path, sha: str) -> str:
    """The task branch carries one commit, so a rebase onto main makes main's tip its parent."""
    return await git_async(cwd, 'rev-parse', f'{sha}^')


# ---------------------------------------------------------------------------
# Scene
# ---------------------------------------------------------------------------


class _Merger:
    """The merger agent's stand-in: records each run and the HEAD it saw, then writes blocked=False."""

    def __init__(self, wf: TaskWorkflow, worktree: Path) -> None:
        self._wf = wf
        self._worktree = worktree
        self.heads: list[str] = []
        self.before_run: Callable[[], object] | None = None

    async def __call__(self, _role, build_prompt, *args, **kwargs) -> AgentResult:
        if self.before_run is not None:
            self.before_run()
        await build_prompt()
        self.heads.append(await git_async(self._worktree, 'rev-parse', 'HEAD'))
        assert self._wf.artifacts is not None
        self._wf.artifacts.write_verdict(
            'merger', _envelope('merger', 'sid', {'blocked': False, 'reason': ''}),
        )
        return AgentResult(success=True, output='resolved')


class _Scene:
    def __init__(
        self, repo: Path, git_ops: GitOps, worktree: Path, tmp: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        self.repo = repo
        self.git_ops = git_ops
        self.worktree = worktree
        self.events = EventStore(tmp / 'runs.db', 'run-1')
        self.queue: asyncio.Queue = asyncio.Queue()
        self.queued: list[MergeRequest] = []
        self.wf = self._workflow()
        self.merger = _install_merger(self.wf, worktree, monkeypatch)

    def _workflow(self) -> TaskWorkflow:
        wf = scene_workflow(
            config=spec_config(self.repo), git_ops=self.git_ops, worktree=self.worktree,
            merge_queue=self.queue, registry=InFlightMergeRegistry(),
        )
        wf.event_store = self.events
        artifacts = TaskArtifacts(self.worktree)
        artifacts.init(TASK, 'T', 'd', base_commit='base')
        wf.artifacts = artifacts
        wf.briefing.build_merger_prompt = AsyncMock(return_value='prompt')
        return wf

    async def head(self) -> str:
        return await git_async(self.worktree, 'rev-parse', 'HEAD')

    async def advance_main(self, name: str) -> str:
        return await asyncio.to_thread(_commit_file, self.repo, name)

    def skip_rows(self) -> list[dict]:
        return self.events.fetch_events_by_type(SKIP_EVENT)

    @contextlib.asynccontextmanager
    async def lane(self, *script: str) -> AsyncIterator[None]:
        """Answer queued requests in order: 'conflict' advances main first; 'done' lands."""
        task = asyncio.create_task(self._answer(script))
        try:
            yield
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def _answer(self, script: tuple[str, ...]) -> None:
        for step in script:
            req = await self.queue.get()
            self.queued.append(req)
            if step == 'conflict':
                await self.advance_main(f'main-{len(self.queued)}.txt')
                req.result.set_result(MergeOutcome('conflict', conflict_details='conflict in x'))
            else:
                main_sha = await git_async(self.repo, 'rev-parse', 'main')
                req.result.set_result(MergeOutcome('done', merge_sha=main_sha))


def _install_merger(
    wf: TaskWorkflow, worktree: Path, monkeypatch: pytest.MonkeyPatch,
) -> _Merger:
    merger = _Merger(wf, worktree)
    monkeypatch.setattr(wf, '_invoke', merger)
    return merger


async def _resolve(wf: TaskWorkflow) -> WorkflowOutcome:
    return await wait_responsive(
        wf._resolve_and_resubmit(TASK, 'conflict in x', merge_phase=True),
        label='resolve and resubmit',
    )


@pytest_asyncio.fixture
async def scene(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Scene:
    repo, git_ops, worktree = await task_repo(tmp_path / 'repo')
    return _Scene(repo, git_ops, worktree, tmp_path, monkeypatch)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


async def test_clean_rebase_that_moves_the_branch_skips_the_merger(scene: _Scene) -> None:
    pre = await scene.head()
    main_tip = await scene.advance_main('main-advance.txt')

    async with scene.lane('done'):
        outcome = await _resolve(scene.wf)

    assert scene.merger.heads == []
    assert [r.pre_rebased for r in scene.queued] == [False]
    assert outcome is WorkflowOutcome.DONE
    rebased = await scene.head()
    assert [r.snapshot_tip for r in scene.queued] == [rebased], (
        'the resubmit after a skip carries the rebased HEAD (Part A with Part B)'
    )
    rows = scene.skip_rows()
    assert len(rows) == 1
    [row] = rows
    assert row['task_id'] == TASK
    assert row['data'] == {
        'branch': FULL_BRANCH, 'pre_rebase_head': pre, 'rebased_head': rebased,
    }
    assert rebased != pre
    assert await _parent(scene.repo, rebased) == main_tip


async def test_rebase_conflict_runs_the_merger(scene: _Scene) -> None:
    _commit_file(scene.repo, 'README.md', 'main edit\n')
    _commit_file(scene.worktree, 'README.md', 'branch edit\n')
    pre = await scene.head()

    async with scene.lane('done'):
        outcome = await _resolve(scene.wf)

    assert scene.merger.heads == [pre], 'the aborted rebase leaves HEAD in place'
    assert scene.skip_rows() == []
    assert len(scene.queued) == 1
    assert outcome is WorkflowOutcome.DONE


async def test_noop_rebase_runs_the_merger(scene: _Scene) -> None:
    pre = await scene.head()

    async with scene.lane('done'):
        outcome = await _resolve(scene.wf)

    assert scene.merger.heads == [pre]
    assert scene.skip_rows() == []
    assert outcome is WorkflowOutcome.DONE


async def test_conflict_after_a_skip_always_runs_the_merger(scene: _Scene) -> None:
    await scene.advance_main('main-advance.txt')

    async with scene.lane('conflict', 'done'):
        outcome = await _resolve(scene.wf)

    assert len(scene.skip_rows()) == 1
    assert len(scene.merger.heads) == 1, 'the conflict after a skip runs the merger'
    main_tip = await git_async(scene.repo, 'rev-parse', 'main')
    assert await _parent(scene.repo, scene.merger.heads[0]) == main_tip, (
        'the second rebase moved the branch too, and the merger still ran'
    )
    assert len(scene.queued) == 2
    assert outcome is WorkflowOutcome.DONE


async def test_withheld_rebase_runs_the_merger_without_rebasing(scene: _Scene) -> None:
    base = await git_async(scene.worktree, 'rev-parse', 'HEAD~1')
    await StackBaseLedger(scene.repo, _runner).record(FULL_BRANCH, base)
    pre = await scene.head()
    await scene.advance_main('main-advance.txt')

    async with scene.lane('done'):
        await _resolve(scene.wf)

    assert scene.merger.heads == [pre], 'a withheld rebase never moves the branch'
    assert scene.skip_rows() == []


async def test_unreadable_head_after_a_moving_rebase_runs_the_merger(
    scene: _Scene, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Fail-safe: the rebase moved the branch, but HEAD cannot be read after it, so the merger runs."""
    await scene.advance_main('main-advance.txt')
    dot_git = scene.worktree / '.git'
    link = dot_git.read_text()
    real_rebase = scene.git_ops.rebase_onto_main

    async def rebase_then_break_the_worktree_link(worktree: Path) -> bool:
        rebased = await real_rebase(worktree)
        # A gitdir that does not exist: git fails here rather than walking up to the repo.
        dot_git.write_text(f'gitdir: {scene.repo.parent / "no-such-gitdir"}\n')
        return rebased

    monkeypatch.setattr(scene.git_ops, 'rebase_onto_main', rebase_then_break_the_worktree_link)
    scene.merger.before_run = lambda: dot_git.write_text(link)

    async with scene.lane('done'):
        outcome = await _resolve(scene.wf)

    rebased = await scene.head()
    assert scene.merger.heads == [rebased], 'the merger ran on the rebased branch'
    assert scene.skip_rows() == []
    assert outcome is WorkflowOutcome.DONE
