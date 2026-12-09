"""The merge gate checks plan.json as it is on disk at submission, not the workflow's in-memory copy (task 13175).

A ruling applied to plan.json while the workflow waits (or a drop the
implementer made in its last turn) must be what the gate, the narrowing pass
and the MergeRequest all read. The worktree is a real git checkout; reaching
the queue is observed through a fake whose ``put`` raises. No merge-lane
module is imported here.
"""

from __future__ import annotations

from pathlib import Path
from typing import Protocol, cast
from unittest.mock import AsyncMock

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _merged_in_branch import git
from _raising_merge_queue import Enqueued, RaisingMergeQueue
from _workflow_helpers import _make, _make_git_ops
from shared.cli_invoke import AgentResult

from orchestrator.workflow import TaskWorkflow, WorkflowOutcome

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_SEED = RepoSeed(files=(('.gitignore', '.task/\n'), ('p.txt', 'p0\n'), ('q.txt', 'q0\n')), message='base')
_NOT_TOUCHED_PREFIX = 'Plan files not touched by branch'
_STEPS = [{'id': 'step-1', 'type': 'impl', 'description': 'edit p', 'status': 'done', 'commit': None}]


class _GatedRequest(Protocol):
    task_files: list[str]


def _gated_files(enqueued: pytest.ExceptionInfo[Enqueued]) -> list[str]:
    return cast(_GatedRequest, enqueued.value.request).task_files


class _Scene:
    def __init__(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.repo = seed_repo(tmp_path / 'repo', _SEED)
        base = git(self.repo, 'rev-parse', 'HEAD')
        worktree = tmp_path / 'wt'
        git(self.repo, 'worktree', 'add', '-q', '-b', 'task/50', str(worktree))
        (worktree / 'p.txt').write_text('p1\n')
        git(worktree, 'commit', '-q', '-am', 'edit p')
        fixture = _make(worktree=worktree, project_root=self.repo)
        self.artifacts = fixture.artifacts
        self.artifacts.update_base_commit(base)
        wf = fixture.wf
        wf._base_commit = base
        wf.git_ops = _make_git_ops(self.repo)
        monkeypatch.setattr(wf.git_ops, 'rebind_branch_to_head', AsyncMock(return_value=True))
        wf.merge_queue = RaisingMergeQueue()
        wf.merge_inflight_registry = None
        wf._module_configs = []
        self.mark_blocked = AsyncMock(return_value=WorkflowOutcome.BLOCKED)
        monkeypatch.setattr(wf, '_mark_blocked', self.mark_blocked)
        self.narrowing_architect = AsyncMock(return_value=AgentResult(success=True, output=''))
        monkeypatch.setattr(wf, '_invoke', self.narrowing_architect)
        self.wf: TaskWorkflow = wf

    def write_plan_on_disk(self, files: list[str], dropped: list[dict] | None = None) -> None:
        plan: dict = {'task_id': '50', 'title': 'T', 'files': files, 'steps': _STEPS}
        if dropped is not None:
            plan['dropped_files'] = dropped
        self.artifacts.write_plan(plan)

    def blocked_reasons(self) -> list[str]:
        return [
            call.args[0] if call.args else call.kwargs['reason']
            for call in self.mark_blocked.call_args_list
        ]


async def test_a_stale_in_memory_file_the_disk_plan_dropped_is_not_gated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scene = _Scene(tmp_path, monkeypatch)
    scene.write_plan_on_disk(['p.txt'], dropped=[{'path': 'q.txt', 'reason': 'ruled no change'}])
    scene.wf.plan = {'files': ['p.txt', 'q.txt'], 'steps': _STEPS}

    with pytest.raises(Enqueued) as enqueued:
        await scene.wf._submit_to_merge_queue('50', merge_phase=True)

    assert 'q.txt' not in _gated_files(enqueued)
    scene.mark_blocked.assert_not_awaited()
    scene.narrowing_architect.assert_not_awaited()


async def test_a_file_the_disk_plan_declares_is_gated_even_when_memory_omits_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scene = _Scene(tmp_path, monkeypatch)
    scene.write_plan_on_disk(['p.txt', 'q.txt'])
    scene.wf.plan = {'files': ['p.txt'], 'steps': _STEPS}

    outcome = await scene.wf._submit_to_merge_queue('50', merge_phase=True)

    assert outcome is WorkflowOutcome.BLOCKED
    [reason] = scene.blocked_reasons()
    assert reason.startswith(_NOT_TOUCHED_PREFIX)
    assert 'q.txt' in reason


async def test_with_no_plan_on_disk_the_in_memory_plan_is_gated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    scene = _Scene(tmp_path, monkeypatch)
    scene.wf.plan = {'files': ['p.txt'], 'steps': _STEPS}

    with pytest.raises(Enqueued) as enqueued:
        await scene.wf._submit_to_merge_queue('50', merge_phase=True)

    assert _gated_files(enqueued) == ['p.txt']
    scene.mark_blocked.assert_not_awaited()
