"""A TaskWorkflow over a real task worktree, for tests of its merge submit and merger paths.

Shared by test_workflow_merge_submit_tip.py and
test_workflow_merger_skip_after_rebase.py (task 10465), whose scenes are the
same: a seeded repo, a ``task/7`` worktree one commit ahead of main built by
``_scene_git.gitops_task_branch`` (isolated repo, git ceiling), and a
TaskWorkflow over a spec-set config with the real GitOps.
"""
from __future__ import annotations

import asyncio
from pathlib import Path
from unittest.mock import MagicMock

from _git_fixtures import seed_repo
from _orch_helpers import pydantic_spec
from _scene_git import gitops_task_branch
from _workflow_helpers import _make_git_ops

from orchestrator.config import OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.merge_lane.types import InFlightMergeRegistry
from orchestrator.workflow import TaskWorkflow

TASK = '7'
FULL_BRANCH = f'task/{TASK}'


async def task_repo(root: Path) -> tuple[Path, GitOps, Path]:
    """Seed a repo at *root* and check out ``task/7`` one commit ahead of main.

    Returns ``(repo, git_ops, worktree)``; the worktree is where
    ``git_ops.create_worktree('7')`` puts it.
    """
    repo = seed_repo(root)
    (repo / '.git' / 'info' / 'exclude').write_text('.worktrees/\n.task/\n')
    git_ops = _make_git_ops(repo)
    worktree = await gitops_task_branch(
        git_ops, TASK, {'task-work.txt': 'task-work\n'}, 'task-work',
    )
    return repo, git_ops, worktree


def spec_config(repo: Path) -> MagicMock:
    """A spec-set OrchestratorConfig rooted at *repo*, branch prefix ``task/``, main ``main``."""
    config = MagicMock(spec_set=pydantic_spec(OrchestratorConfig))
    config.git.branch_prefix = 'task/'
    config.git.main_branch = 'main'
    config.fused_memory.project_id = 'dark_factory'
    config.fused_memory.url = 'http://localhost:8002'
    config.max_review_cycles = 2
    config.max_amendment_rounds = 1
    config.lock_depth = 2
    config.steward_completion_timeout = 300.0
    config.project_root = repo
    config.narrow_merge_gate.enabled = False  # intake reads no git to pick a lane
    return config


def scene_workflow(
    *,
    config: MagicMock,
    git_ops: GitOps,
    worktree: Path,
    merge_queue: asyncio.Queue,
    registry: InFlightMergeRegistry | None,
) -> TaskWorkflow:
    """A TaskWorkflow for task 7 at *worktree*, with an empty plan and no event store."""
    assignment = MagicMock()
    assignment.task_id = TASK
    assignment.task = {'id': TASK, 'title': 'T', 'description': 'd'}
    assignment.modules = []
    wf = TaskWorkflow(
        assignment=assignment,
        config=config,
        git_ops=git_ops,
        scheduler=MagicMock(),
        briefing=MagicMock(),
        mcp=MagicMock(),
        merge_queue=merge_queue,
        merge_inflight_registry=registry,
    )
    wf.worktree = worktree
    wf.plan = {}
    return wf
