"""A TaskWorkflow rigged to ``run()`` over a task row that may carry a ``merge_rejoin`` stamp.

The worktree is real; planning is recorded rather than run, and each merge
request reaching the queue is answered with the next of ``answers``, else
``done``. Shared by the workflow-entry tests and the restart-rejoin boundary
tests, so both drive the dispatched workflow's public ``run()``.

Given a real ``GitOps`` (``git_ops=``), the start runs the real
``GitOps.create_worktree`` reuse path, which rebases the task branch onto main,
and the merge phase's own git calls are real; the fake merge worker then lands
each request on main as a real merge commit of the branch's tree.
"""

from __future__ import annotations

import asyncio
import subprocess
from collections.abc import Awaitable, Callable
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _workflow_helpers import _Fixture, _make
from escalation.queue import EscalationQueue
from shared.merge_rejoin_record import MERGE_REJOIN_METADATA_KEY

from orchestrator.artifacts import TaskArtifacts
from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.event_store import EventType
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane import MergeOutcome
from orchestrator.module_charter import derive_modules
from orchestrator.workflow import WorkflowOutcome

MERGE_SHA = 'c' * 40

IsAncestor = Callable[[str, str], Awaitable[bool]]


def git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ['git', *args], cwd=cwd, capture_output=True, text=True, check=True,
    ).stdout.strip()


def git_head(worktree: Path) -> str:
    return git(worktree, 'rev-parse', 'HEAD')


class RejoinWorkflowRig:
    def __init__(
        self, *, worktree: Path, project_root: Path, escalations_dir: Path,
        monkeypatch: pytest.MonkeyPatch, task_files: list[str],
        task_id: str = '50', is_ancestor: IsAncestor | None = None,
        git_ops: GitOps | None = None, steward_factory: type | None = None,
    ) -> None:
        self.worktree = worktree
        self.steward_factory = steward_factory
        self.answers: list[Any] = []
        self.project_root = project_root
        self.escalations_dir = escalations_dir
        self.monkeypatch = monkeypatch
        self.task_files = list(task_files)
        self.task_id = task_id
        self.real_git_ops = git_ops
        self.head = git_head(worktree) if worktree.exists() else ''
        self._is_ancestor = is_ancestor or self._is_head
        self._dispatch()

    def redispatch(self) -> None:
        """A later dispatch of the same task: a fresh workflow over the same worktree and row."""
        metadata = dict(self.wf.task.get('metadata') or {})
        self._dispatch()
        self.wf.task['metadata'] = metadata

    def _dispatch(self) -> None:
        self.f: _Fixture = _make(
            worktree=self.worktree, project_root=self.project_root,
            task_id=self.task_id, branch_on_main=False, steward_factory=self.steward_factory,
        )
        wf = self.f.wf
        wf.modules = derive_modules(self.task_files, wf.config.lock_depth, task_id=wf.task_id)
        wf.worktree = None
        if self.real_git_ops is None:
            wf.git_ops.create_worktree = AsyncMock(return_value=SimpleNamespace(
                path=self.worktree, reify_debug_port=None, base_commit=self.head,
            ))
        else:
            wf.git_ops = self.real_git_ops
            wf.config.pre_merge_reverify = False
        self.monkeypatch.setattr(wf, '_sync_worktree_venvs', AsyncMock())
        self.artifacts = TaskArtifacts.for_task(self.worktree, wf.task_id)
        if self.worktree.exists():
            self.artifacts.init(wf.task_id, 'T', 'd', base_commit=self.head)
        wf.escalation_queue = self.escalations = EscalationQueue(self.escalations_dir)
        wf.event_store = self.event_store = MagicMock()
        self.event_store.emit.return_value = 1
        wf.config.unblock_auto.enabled = False
        wf.config.max_merge_retries = 1
        wf.config.max_pre_merge_retries = 1
        wf.config.max_consecutive_merge_thrash = OrchestratorConfig.model_fields['max_consecutive_merge_thrash'].default
        wf.config.merge_train_former_enabled = False
        wf.config.timeouts.steward = 0.1
        wf.config.steward_completion_timeout = 0.1
        wf.scheduler.get_task = AsyncMock(side_effect=self._live_row)
        self.monkeypatch.setattr(wf, '_recover_if_already_merged', AsyncMock(return_value=None))
        self.plan = AsyncMock(return_value=WorkflowOutcome.DONE)
        self.monkeypatch.setattr(wf, '_plan', self.plan)
        if self.real_git_ops is None:
            wf.git_ops.is_ancestor = AsyncMock(side_effect=self._is_ancestor)
            wf.git_ops.rebase_onto_main = AsyncMock(return_value=False)
            wf.git_ops.head_carries_changes_of = GitOps(GitConfig(), self.worktree).head_carries_changes_of
        wf.git_ops.merge_tree_conflicts = AsyncMock(
            return_value=SimpleNamespace(clean=True, conflicted_paths=[]),
        )
        wf.git_ops.rebind_branch_to_head = AsyncMock(return_value=True)
        wf.git_ops.get_merge_commit_diff_files = AsyncMock(return_value=([], None))
        wf.git_ops.get_files_touched_in_branch = AsyncMock(return_value=(list(self.task_files), None))
        wf.git_ops.merge_base_with_main = AsyncMock(return_value=None)
        wf.git_ops.branch_tip_if_no_commits_beyond = AsyncMock(return_value=None)
        wf.git_ops.release_lane_for_terminal_task = AsyncMock()
        wf.merge_queue = self.merge_queue = asyncio.Queue()
        self.merge_and_finalise = AsyncMock(wraps=wf._merge_and_finalise)
        self.monkeypatch.setattr(wf, '_merge_and_finalise', self.merge_and_finalise)
        self.requests: list[Any] = []
        self.writes_before_submit: list[Any] = []
        self.report: Any = None

    @property
    def wf(self):
        return self.f.wf

    async def _live_row(self, task_id: str) -> dict:
        return {'id': task_id, 'metadata': dict(self.wf.task.get('metadata') or {})}

    async def _is_head(self, ancestor: str, descendant: str) -> bool:
        return descendant == self.head and ancestor == self.head

    async def run(self) -> WorkflowOutcome:
        """The workflow run's outcome, awaited with no deadline: a starved host stretches its child git work without bound.

        A merge worker that dies first raises its own error, since its request would never be answered.
        A real hang is left to the per-test timeout.
        """
        worker = asyncio.create_task(self._answer_merge_requests())
        run = asyncio.create_task(self.wf.run())
        try:
            await asyncio.wait({run, worker}, return_when=asyncio.FIRST_COMPLETED)
            if not run.done():
                worker.result()
            self.report = run.result()
            return self.report.outcome
        finally:
            run.cancel()
            worker.cancel()
            await asyncio.gather(run, worker, return_exceptions=True)

    async def _answer_merge_requests(self) -> None:
        while True:
            req = await self.merge_queue.get()
            if not self.requests:
                self.writes_before_submit = list(self.f.update_task.call_args_list)
            self.requests.append(req)
            req.result.set_result(self.answers.pop(0) if self.answers else MergeOutcome(
                status='done', merge_sha=self._landed(req),
            ))

    def _landed(self, req: Any) -> str:
        """The merge sha a ``done`` answer names: a real merge of the branch's tree onto main in real-git mode."""
        if self.real_git_ops is None:
            return MERGE_SHA
        tip = git_head(req.worktree)
        merge = git(
            self.project_root, 'commit-tree', f'{tip}^{{tree}}', '-p', 'main', '-p', tip,
            '-m', f'Merge task {self.task_id}',
        )
        git(self.project_root, 'update-ref', 'refs/heads/main', merge)
        return merge

    def rejoin_events(self) -> list[dict[str, Any]]:
        return [
            call.kwargs['data'] for call in self.event_store.emit.call_args_list
            if call.args == (EventType.task_rejoined_merge,)
        ]

    def rejoin_writes(self, calls: list[Any] | None = None) -> list[dict]:
        chosen = self.f.update_task.call_args_list if calls is None else calls
        payloads = [
            (call.args[1] if len(call.args) > 1 else call.kwargs.get('metadata'), call.kwargs)
            for call in chosen
        ]
        return [
            metadata[MERGE_REJOIN_METADATA_KEY] for metadata, kwargs in payloads
            if isinstance(metadata, dict)
            and set(metadata) == {MERGE_REJOIN_METADATA_KEY}
            and kwargs.get('metadata_mode', 'merge') == 'merge'
        ]
