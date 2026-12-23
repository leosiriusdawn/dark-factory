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
import subprocess
from collections.abc import AsyncIterator
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from _git_fixtures import seed_repo
from _orch_helpers import pydantic_spec, wait_responsive
from _workflow_helpers import _make_git_ops
from shared.cli_result import AgentResult

from orchestrator.artifacts import TaskArtifacts
from orchestrator.branch_stack import StackBaseLedger
from orchestrator.config import OrchestratorConfig
from orchestrator.event_store import EventStore
from orchestrator.mcp.verdict_tools import _envelope
from orchestrator.merge_lane.types import MergeOutcome, MergeRequest
from orchestrator.workflow import TaskWorkflow
from orchestrator.workflow_types import WorkflowOutcome

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

TASK = '7'
FULL_BRANCH = f'task/{TASK}'
SKIP_EVENT = 'merger_skipped_after_rebase'  # a string, so this file imports at base


# ---------------------------------------------------------------------------
# Real-git helpers
# ---------------------------------------------------------------------------


async def _runner(args: list[str], *, cwd: Path) -> tuple[int, str, str]:
    """A GitRunner: ``(args, *, cwd) -> (rc, stdout, stderr)``."""
    proc = await asyncio.create_subprocess_exec(
        *args, cwd=cwd,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    out, err = await proc.communicate()
    return proc.returncode or 0, out.decode(), err.decode()


async def _git(cwd: Path, *args: str) -> str:
    rc, out, err = await _runner(['git', *args], cwd=cwd)
    assert rc == 0, f'git {args} failed: {err}'
    return out.strip()


async def _commit(cwd: Path, name: str, content: str | None = None) -> str:
    (cwd / name).write_text(content if content is not None else f'{name}\n')
    await _git(cwd, 'add', name)
    await _git(cwd, 'commit', '-q', '-m', f'edit {name}')
    return await _git(cwd, 'rev-parse', 'HEAD')


async def _parent(cwd: Path, commit: str) -> str:
    """The task branch carries one commit, so a rebase onto main makes main's tip its parent."""
    return await _git(cwd, 'rev-parse', f'{commit}^')


def _git_sync(cwd: Path, *args: str) -> None:
    subprocess.run(['git', *args], cwd=cwd, check=True, capture_output=True)


# ---------------------------------------------------------------------------
# Scene
# ---------------------------------------------------------------------------


class _Merger:
    """The merger agent's stand-in: records each run and the HEAD it saw, then writes blocked=False."""

    def __init__(self, wf: TaskWorkflow, worktree: Path) -> None:
        self._wf = wf
        self._worktree = worktree
        self.heads: list[str] = []

    async def __call__(self, _role, build_prompt, *args, **kwargs) -> AgentResult:
        await build_prompt()
        self.heads.append(await _git(self._worktree, 'rev-parse', 'HEAD'))
        assert self._wf.artifacts is not None
        self._wf.artifacts.write_verdict(
            'merger', _envelope('merger', 'sid', {'blocked': False, 'reason': ''}),
        )
        return AgentResult(success=True, output='resolved')


class _Scene:
    def __init__(
        self, repo: Path, worktree: Path, tmp: Path, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        self.repo = repo
        self.worktree = worktree
        self.events = EventStore(tmp / 'runs.db', 'run-1')
        self.queue: asyncio.Queue = asyncio.Queue()
        self.queued: list[MergeRequest] = []
        self.wf = self._workflow()
        self.merger = _install_merger(self.wf, worktree, monkeypatch)

    def _workflow(self) -> TaskWorkflow:
        assignment = MagicMock()
        assignment.task_id = TASK
        assignment.task = {'id': TASK, 'title': 'T', 'description': 'd'}
        assignment.modules = []
        config = MagicMock(spec_set=pydantic_spec(OrchestratorConfig))
        config.git.branch_prefix = 'task/'
        config.git.main_branch = 'main'
        config.fused_memory.project_id = 'dark_factory'
        config.fused_memory.url = 'http://localhost:8002'
        config.max_review_cycles = 2
        config.max_amendment_rounds = 1
        config.lock_depth = 2
        config.steward_completion_timeout = 300.0
        config.project_root = self.repo
        config.narrow_merge_gate.enabled = False
        wf = TaskWorkflow(
            assignment=assignment,
            config=config,
            git_ops=_make_git_ops(self.repo),
            scheduler=MagicMock(),
            briefing=MagicMock(),
            mcp=MagicMock(),
            merge_queue=self.queue,
            merge_inflight_registry=None,
        )
        wf.worktree = self.worktree
        wf.plan = {}
        wf.event_store = self.events
        artifacts = TaskArtifacts(self.worktree)
        artifacts.init(TASK, 'T', 'd', base_commit='base')
        wf.artifacts = artifacts
        wf.briefing.build_merger_prompt = AsyncMock(return_value='prompt')
        return wf

    async def head(self) -> str:
        return await _git(self.worktree, 'rev-parse', 'HEAD')

    async def advance_main(self, name: str) -> str:
        return await _commit(self.repo, name)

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
                main_sha = await _git(self.repo, 'rev-parse', 'main')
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


@pytest.fixture
def scene(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> _Scene:
    repo = seed_repo(tmp_path / 'repo')
    (repo / '.git' / 'info' / 'exclude').write_text('.worktrees/\n.task/\n')
    worktree = repo / '.worktrees' / TASK
    _git_sync(repo, 'worktree', 'add', '-q', '-b', FULL_BRANCH, str(worktree), 'main')
    (worktree / 'task-work.txt').write_text('task-work\n')
    _git_sync(worktree, 'add', 'task-work.txt')
    _git_sync(worktree, 'commit', '-q', '-m', 'task-work')
    return _Scene(repo, worktree, tmp_path, monkeypatch)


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
    rows = scene.skip_rows()
    assert len(rows) == 1
    [row] = rows
    assert row['task_id'] == TASK
    rebased = await scene.head()
    assert row['data'] == {
        'branch': FULL_BRANCH, 'pre_rebase_head': pre, 'rebased_head': rebased,
    }
    assert rebased != pre
    assert await _parent(scene.repo, rebased) == main_tip


async def test_rebase_conflict_runs_the_merger(scene: _Scene) -> None:
    await _commit(scene.repo, 'README.md', 'main edit\n')
    await _commit(scene.worktree, 'README.md', 'branch edit\n')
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
    main_tip = await _git(scene.repo, 'rev-parse', 'main')
    assert await _parent(scene.repo, scene.merger.heads[0]) == main_tip, (
        'the second rebase moved the branch too, and the merger still ran'
    )
    assert len(scene.queued) == 2
    assert outcome is WorkflowOutcome.DONE


async def test_withheld_rebase_runs_the_merger_without_rebasing(scene: _Scene) -> None:
    base = await _git(scene.worktree, 'rev-parse', 'HEAD~1')
    await StackBaseLedger(scene.repo, _runner).record(FULL_BRANCH, base)
    pre = await scene.head()
    await scene.advance_main('main-advance.txt')

    async with scene.lane('done'):
        await _resolve(scene.wf)

    assert scene.merger.heads == [pre], 'a withheld rebase never moves the branch'
    assert scene.skip_rows() == []
