"""How GitOps's rebase primitives behave behind the recovery guard (task 5697).

A failed rebase is aborted through
``orchestrator/src/orchestrator/rebase_recovery.py::guarded_abort``.  When
that abort itself fails and leaves the rebase in progress, the worktree is
half-applied, so ``rebase_onto_main`` raises ``WedgedWorktreeError`` rather
than returning the False that callers read as "failed, tree clean".

The abort failure is scripted on the runner each GitOps is built with.
"""

from __future__ import annotations

import logging
import os
import time
from pathlib import Path

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _git_runner_fakes import ScriptedGitRunner
from _git_runner_fakes import git_runner as git_runner
from _scene_git import commit, git
from shared.git_async import GitRunner, run_git

from orchestrator.config import GitConfig
from orchestrator.git_ops import GitOps
from orchestrator.rebase_recovery import WedgedWorktreeError

pytestmark = [pytest.mark.medium, pytest.mark.asyncio]

_BASE = 'line1\nline2\nline3\n'
_FEATURE = 'line1\nFEATURE\nline3\n'
_MAIN = 'line1\nMAIN\nline3\n'


def _make_git_ops(repo: Path, *, runner: GitRunner = run_git) -> GitOps:
    config = GitConfig(
        main_branch='main',
        branch_prefix='task/',
        remote='origin',
        worktree_dir='.worktrees',
        push_after_advance=False,
    )
    return GitOps(config, repo, runner=runner)


def _task_worktree(tmp_path: Path, *, main_text: str) -> tuple[Path, Path]:
    """A repo whose task/X worktree commits _FEATURE over _BASE, with main then on *main_text*."""
    repo = seed_repo(
        tmp_path / 'repo',
        RepoSeed(files=(('f.txt', _BASE), ('.gitignore', '.task/\n')), message='base'),
    )
    wt = repo / '.worktrees' / 'X'
    git(repo, 'worktree', 'add', '-b', 'task/X', str(wt), 'main')
    commit(wt, 'feature', {'f.txt': _FEATURE})
    commit(repo, 'main moves', {'f.txt': main_text})
    return repo, wt


def _conflicting_task_worktree(tmp_path: Path) -> tuple[Path, Path]:
    return _task_worktree(tmp_path, main_text=_MAIN)


def _rebase_dir(wt: Path) -> Path:
    return wt / git(wt, 'rev-parse', '--git-path', 'rebase-merge')


async def test_a_wedged_abort_raises(tmp_path: Path, git_runner: ScriptedGitRunner) -> None:
    _, wt = _conflicting_task_worktree(tmp_path)
    ops = _make_git_ops(tmp_path / 'repo', runner=git_runner)
    git_runner.fail('git', 'rebase', '--abort')

    with pytest.raises(WedgedWorktreeError) as excinfo:
        await ops.rebase_onto_main(wt)

    assert excinfo.value.outcome.worktree == wt
    assert excinfo.value.outcome.rc != 0
    assert _rebase_dir(wt).exists()
    git(wt, '-c', 'rerere.enabled=false', 'rebase', '--abort')


async def test_a_clean_abort_returns_false(tmp_path: Path) -> None:
    _, wt = _conflicting_task_worktree(tmp_path)
    ops = _make_git_ops(tmp_path / 'repo')

    assert await ops.rebase_onto_main(wt) is False
    assert not _rebase_dir(wt).exists()


async def test_a_refused_rebase_returns_false_even_when_the_abort_fails(
    tmp_path: Path, git_runner: ScriptedGitRunner,
) -> None:
    """Nothing is in progress, so the failed abort wedges nothing."""
    _, wt = _conflicting_task_worktree(tmp_path)
    (wt / 'f.txt').write_text('dirty\n')
    ops = _make_git_ops(tmp_path / 'repo', runner=git_runner)
    git_runner.fail('git', 'rebase', '--abort')

    assert await ops.rebase_onto_main(wt) is False
    assert not _rebase_dir(wt).exists()
    assert git_runner.matching('git', 'rebase', '--abort'), 'the guarded abort never ran'


async def test_a_stale_cherry_pick_marker_beside_a_refused_rebase_is_not_a_wedge(
    tmp_path: Path, git_runner: ScriptedGitRunner,
) -> None:
    """Only the rebase's own state makes a failed rebase abort a wedge."""
    _, wt = _conflicting_task_worktree(tmp_path)
    git(wt, 'update-ref', 'CHERRY_PICK_HEAD', 'HEAD')
    (wt / 'f.txt').write_text('staged\n')
    git(wt, 'add', 'f.txt')
    ops = _make_git_ops(tmp_path / 'repo', runner=git_runner)
    git_runner.fail('git', 'rebase', '--abort')

    assert await ops.rebase_onto_main(wt) is False
    assert not _rebase_dir(wt).exists()
    assert git_runner.matching('git', 'rebase', '--abort'), 'the guarded abort never ran'
    assert (wt / git(wt, 'rev-parse', '--git-path', 'CHERRY_PICK_HEAD')).exists()


async def test_rebase_preserving_task_commits_propagates_the_wedge(
    tmp_path: Path, git_runner: ScriptedGitRunner,
) -> None:
    _, wt = _conflicting_task_worktree(tmp_path)
    ops = _make_git_ops(tmp_path / 'repo', runner=git_runner)
    git_runner.fail('git', 'rebase', '--abort')

    with pytest.raises(WedgedWorktreeError) as excinfo:
        await ops.rebase_preserving_task_commits(wt)

    assert excinfo.value.outcome.worktree == wt
    git(wt, '-c', 'rerere.enabled=false', 'rebase', '--abort')


def _member(ops: GitOps, member_id: str, filename: str, content: str) -> Path:
    """A task/<member_id> branch cut from main, in its own worktree, with one commit."""
    wt = ops.worktree_base / member_id
    wt.parent.mkdir(parents=True, exist_ok=True)
    git(ops.project_root, 'worktree', 'add', '-b', f'task/{member_id}', str(wt), 'main')
    commit(wt, f'add {filename}', {filename: content})
    return wt


async def test_stack_train_branches_ejects_a_member_whose_abort_wedged(
    tmp_path: Path, git_runner: ScriptedGitRunner, caplog,
) -> None:
    repo = seed_repo(
        tmp_path / 'repo',
        RepoSeed(files=(('f.txt', _BASE), ('.gitignore', '.task/\n')), message='base'),
    )
    ops = _make_git_ops(repo, runner=git_runner)
    _member(ops, 'ta', 'foo.txt', 'version: alpha\n')
    _member(ops, 'tb', 'bar.txt', 'bar content\n')
    tc_wt = _member(ops, 'tc', 'foo.txt', 'version: gamma\n')
    git_runner.fail('git', 'rebase', '--abort')

    with caplog.at_level(logging.WARNING, logger='orchestrator.git_ops'):
        result = await ops.stack_train_branches(['ta', 'tb', 'tc'])

    assert result.survivors == ['ta', 'tb']
    assert result.ejected == ['tc']
    wedge_warnings = [
        r.getMessage() for r in caplog.records
        if 'task/tc' in r.getMessage() and str(tc_wt) in r.getMessage()
    ]
    assert wedge_warnings, [r.getMessage() for r in caplog.records]


async def test_an_abandoned_index_lock_does_not_fail_a_clean_rebase(tmp_path: Path) -> None:
    """An unheld two-hour-old index.lock is swept before the rebase, not after."""
    _, wt = _task_worktree(tmp_path, main_text=_BASE + 'appended\n')
    lock = Path(git(wt, 'rev-parse', '--absolute-git-dir')) / 'index.lock'
    lock.touch()
    two_hours_ago = time.time() - 7200
    os.utime(lock, (two_hours_ago, two_hours_ago))
    ops = _make_git_ops(tmp_path / 'repo')

    assert await ops.rebase_onto_main(wt) is True
    assert not lock.exists()
