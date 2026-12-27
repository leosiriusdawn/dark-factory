"""Review is not run again after a clean replay at a later start (plans/start-on-queued-work-prd.md section 14, open question 3).

A task started on queued work is replayed onto a new base at its later start.
The replay changes HEAD's tree, so the task-2749 tree-hash verdict cache
misses; the own work the reviewer passed is unchanged, so a passing verdict
recorded under the branch's own-delta key
(``orchestrator/src/orchestrator/review_own_delta.py::own_delta_review_key``)
stands.  A changed own delta, an unstacked branch, and a verdict minted under
another reviewer config are all reviewed again.

The review loop runs through ``_review_loop_harness.review_loop_workflow``
over a real repository and a real stack-base ledger; the reviewer is the
harness's scripted review call, counted per dispatch.
"""

from __future__ import annotations

from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from _git import run as _run
from _review_loop_harness import review_loop_workflow
from _stacked_holder_scene import base_on_holder, stacked_on_holder
from _stacked_repo import add_worktree, commit_files, git, ledger_of, make_repo, rev_parse
from shared.early_start_mark import EARLY_START_METADATA_KEY, early_start_mark

from orchestrator.artifacts import TaskArtifacts
from orchestrator.branch_stack import restack_own_delta
from orchestrator.git_ops import GitOps
from orchestrator.workflow import TaskWorkflow, WorkflowOutcome

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

TASK = 'N'


class _Repo:
    """task/N in a real repository, stacked on holder H's tip or cut from main."""

    def __init__(self, git_ops: GitOps, worktree: Path, base: str, holder_tip: str | None) -> None:
        self.git_ops = git_ops
        self.worktree = worktree
        self.base = base
        self.holder_tip = holder_tip
        # A launch that stacks a branch marks its task; only a marked task's
        # review reads the stack-base ledger.
        self.marked = holder_tip is not None

    async def move_main(self) -> None:
        await commit_files(self.git_ops.project_root, {'m.txt': 'main moved\n'}, 'main moves')

    async def replay_onto_a_new_base(self) -> None:
        """The later start's clean replay: own commits onto main plus H's tip, recorded."""
        assert self.holder_tip is not None
        await self.move_main()
        new_base = await base_on_holder(self.git_ops, self.holder_tip)
        ledger = ledger_of(self.git_ops)
        await restack_own_delta(
            _run, self.worktree, ledger=ledger, branch=f'task/{TASK}', onto=new_base,
            record=await ledger.read(f'task/{TASK}'), upstream=self.base,
        )
        assert (await ledger.read(f'task/{TASK}')).base == new_base
        assert await rev_parse(self.worktree, 'HEAD^') == new_base
        self.base = new_base

    async def rebase_onto_main(self) -> None:
        """An unstacked branch's ordinary rebase onto a moved main."""
        await self.move_main()
        await git(self.worktree, 'rebase', 'main')

    async def own_commit(self) -> None:
        await commit_files(self.worktree, {'n2.txt': 'more own work\n'}, 'N: more own work')


async def _stacked(tmp_path: Path) -> _Repo:
    scene = await stacked_on_holder(tmp_path / 'repo', TASK)
    return _Repo(scene.git_ops, scene.worktree, scene.base, scene.holder_tip)


async def _unstacked(tmp_path: Path) -> _Repo:
    git_ops = await make_repo(tmp_path / 'repo')
    worktree = await add_worktree(git_ops, TASK, 'main')
    await commit_files(worktree, {'n.txt': 'n\n'}, 'N: own work')
    return _Repo(git_ops, worktree, await rev_parse(git_ops.project_root, 'main'), None)


def _dispatch(
    tmp_path: Path, repo: _Repo, name: str, *,
    artifacts: TaskArtifacts | None = None, reviewer_model: str = 'sonnet',
) -> TaskWorkflow:
    """One dispatch's review loop on *repo*'s real worktree, branch and ledger.

    *artifacts* carries an earlier dispatch's task artifacts (and its verdict
    cache) into this one, as a re-dispatch of the same task finds them.
    """
    wf = review_loop_workflow(tmp_path / name, task_id=TASK)
    if artifacts is not None:
        wf.artifacts = artifacts
    git_ops = cast(MagicMock, wf.git_ops)
    git_ops.project_root = repo.git_ops.project_root
    git_ops.config = repo.git_ops.config
    git_ops.get_head_tree_hash = repo.git_ops.get_head_tree_hash
    cast(MagicMock, wf.config).models.reviewer = reviewer_model
    if repo.marked:
        wf.task['metadata'] = {EARLY_START_METADATA_KEY: early_start_mark()}
    scheduler = cast(MagicMock, wf.scheduler)
    scheduler.get_task = AsyncMock(return_value=dict(wf.task))
    wf.worktree = repo.worktree
    return wf


def _reviews(wf: TaskWorkflow) -> int:
    return cast(AsyncMock, wf._review).await_count


async def _run_review_loop(wf: TaskWorkflow) -> None:
    assert await wf._execute_verify_review_loop() == WorkflowOutcome.DONE


async def _first_dispatch_passes(tmp_path: Path, repo: _Repo) -> TaskWorkflow:
    first = _dispatch(tmp_path, repo, 'first')
    await _run_review_loop(first)
    assert _reviews(first) == 1
    return first


async def _later_dispatch(
    tmp_path: Path, repo: _Repo, first: TaskWorkflow, *, reviewer_model: str = 'sonnet',
) -> TaskWorkflow:
    assert first.artifacts is not None
    later = _dispatch(
        tmp_path, repo, 'later', artifacts=first.artifacts, reviewer_model=reviewer_model,
    )
    await _run_review_loop(later)
    return later


class TestReviewAfterAReplayAtALaterStart:
    async def test_a_clean_replay_of_passed_own_work_is_not_reviewed_again(self, tmp_path: Path) -> None:
        repo = await _stacked(tmp_path)
        first = await _first_dispatch_passes(tmp_path, repo)
        tree_before = await repo.git_ops.get_head_tree_hash(repo.worktree)

        await repo.replay_onto_a_new_base()

        assert await repo.git_ops.get_head_tree_hash(repo.worktree) != tree_before
        later = await _later_dispatch(tmp_path, repo, first)
        assert _reviews(later) == 0

    async def test_more_own_work_after_the_replay_is_reviewed(self, tmp_path: Path) -> None:
        repo = await _stacked(tmp_path)
        first = await _first_dispatch_passes(tmp_path, repo)

        await repo.replay_onto_a_new_base()
        await repo.own_commit()

        later = await _later_dispatch(tmp_path, repo, first)
        assert _reviews(later) == 1

    async def test_a_stacked_branch_whose_task_carries_no_mark_is_reviewed_as_today(
        self, tmp_path: Path,
    ) -> None:
        repo = await _stacked(tmp_path)
        repo.marked = False
        first = await _first_dispatch_passes(tmp_path, repo)

        await repo.replay_onto_a_new_base()

        later = await _later_dispatch(tmp_path, repo, first)
        assert _reviews(later) == 1

    async def test_an_unstacked_branch_whose_tree_changed_is_reviewed_as_today(self, tmp_path: Path) -> None:
        repo = await _unstacked(tmp_path)
        first = await _first_dispatch_passes(tmp_path, repo)

        await repo.rebase_onto_main()

        later = await _later_dispatch(tmp_path, repo, first)
        assert _reviews(later) == 1

    async def test_a_verdict_minted_under_another_reviewer_config_is_not_honoured(
        self, tmp_path: Path,
    ) -> None:
        repo = await _stacked(tmp_path)
        first = await _first_dispatch_passes(tmp_path, repo)

        await repo.replay_onto_a_new_base()

        later = await _later_dispatch(tmp_path, repo, first, reviewer_model='opus')
        assert _reviews(later) == 1
