"""A branch stacked on holder H's tip, in a real repository (task 12591).

task/<name> is cut from a base of main plus holder H's tip, that base is
recorded for it in the stack-base ledger, and it carries one own commit
adding ``n.txt``.  Shared by test_review_own_delta.py and
test_workflow_later_start_review.py, because a test file never imports
another test file.  Builders only: nothing here asserts a test's
expectation beyond the base being built.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from _git import run as _run
from _stacked_repo import add_worktree, commit_files, ledger_of, make_repo

from orchestrator.branch_stack import BaseEdge, EdgeKind
from orchestrator.git_ops import GitOps
from orchestrator.stack_base_builder import BaseTip, BuiltBase, build_base

HOLDER = 'H'


async def base_on_holder(git_ops: GitOps, holder_tip: str) -> str:
    """A fresh base commit of main plus *holder_tip*, as a launch builds one."""
    built = await build_base(
        _run, git_ops.project_root, main='main',
        tips=[BaseTip(BaseEdge(HOLDER, holder_tip, EdgeKind.LOCK), 1.0)],
    )
    assert isinstance(built, BuiltBase), built
    return built.commit


@dataclass
class StackedOnHolder:
    git_ops: GitOps
    worktree: Path
    base: str
    holder_tip: str


async def stacked_on_holder(root: Path, name: str) -> StackedOnHolder:
    """task/*name* in a new repository at *root*, recorded on a base of main plus H's tip, with one own commit."""
    git_ops = await make_repo(root)
    holder = await add_worktree(git_ops, HOLDER, 'main')
    holder_tip = await commit_files(holder, {'h.txt': 'h\n'}, f'{HOLDER}: work')
    base = await base_on_holder(git_ops, holder_tip)
    worktree = await add_worktree(git_ops, name, base)
    await ledger_of(git_ops).record(f'task/{name}', base)
    await commit_files(worktree, {'n.txt': 'n\n'}, f'{name}: own work')
    return StackedOnHolder(git_ops, worktree, base, holder_tip)
