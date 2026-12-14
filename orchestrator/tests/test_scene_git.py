"""The real-git scene branch builder in ``_scene_git``: its shape, fidelity, cost and isolation.

``task_branch_worktree`` stands in for ``GitOps.create_worktree`` plus
``GitOps.commit`` as scene setup, so these tests pin that the branch it builds
is the one the production recipe builds, at a fixed and small spawn count.
"""
from __future__ import annotations

from pathlib import Path

import pytest
from _git_fixtures import seed_repo
from _orch_helpers import NonIsolatedGitRepoError, count_git_spawns
from _scene_git import SCENE_BRANCH_GIT_SPAWNS, git, gitops_task_branch, task_branch_worktree
from _workflow_helpers import _make_git_ops

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

FILES = {'src/feature.py': 'VALUE = 1\n', 'notes.md': '# notes\n'}


async def test_builds_a_one_commit_branch_checked_out_in_the_named_worktree(tmp_path: Path) -> None:
    repo = seed_repo(tmp_path / 'repo')
    main_tip = git(repo, 'rev-parse', 'main')
    worktree = repo / '.worktrees' / 'feat'

    returned = await task_branch_worktree(
        repo, branch='task/feat', worktree=worktree, files=FILES, message='Add feature',
    )

    assert returned == worktree
    assert git(worktree, 'rev-parse', '--abbrev-ref', 'HEAD') == 'task/feat'
    assert git(repo, 'rev-parse', 'task/feat^1') == main_tip
    assert set(git(repo, 'diff', '--name-only', 'main', 'task/feat').splitlines()) == set(FILES)
    for rel, text in FILES.items():
        assert git(repo, 'show', f'task/feat:{rel}') + '\n' == text
    assert git(repo, 'show', '-s', '--format=%s', 'task/feat') == 'Add feature'
    assert git(worktree, 'status', '--porcelain') == ''


async def test_matches_the_create_worktree_and_commit_recipe(tmp_path: Path) -> None:
    production_repo = seed_repo(tmp_path / 'production')
    scene_repo = seed_repo(tmp_path / 'scene')
    production_ops = _make_git_ops(production_repo)
    scene_ops = _make_git_ops(scene_repo)
    name, message = 'feat', 'Add feature'

    production_wt = (await production_ops.create_worktree(name)).path
    for rel, text in FILES.items():
        (production_wt / rel).parent.mkdir(parents=True, exist_ok=True)
        (production_wt / rel).write_text(text)
    await production_ops.commit(production_wt, message)

    branch = f'{scene_ops.config.branch_prefix}{name}'
    scene_wt = await gitops_task_branch(scene_ops, name, FILES, message)

    assert git(production_wt, 'rev-parse', '--abbrev-ref', 'HEAD') == branch
    assert git(scene_wt, 'rev-parse', '--abbrev-ref', 'HEAD') == branch
    assert (
        production_wt.resolve().relative_to(production_repo.resolve())
        == scene_wt.resolve().relative_to(scene_repo.resolve())
    )
    assert git(production_repo, 'rev-parse', f'{branch}^{{tree}}') == git(
        scene_repo, 'rev-parse', f'{branch}^{{tree}}',
    )
    assert git(production_repo, 'rev-parse', 'main') == git(scene_repo, 'rev-parse', 'main')
    assert git(production_repo, 'rev-parse', f'{branch}^1') == git(
        scene_repo, 'rev-parse', f'{branch}^1',
    ) == git(scene_repo, 'rev-parse', 'main')


async def test_a_failed_add_is_retried_onto_the_branch_it_left_behind(tmp_path: Path) -> None:
    repo = seed_repo(tmp_path / 'repo')
    main_tip = git(repo, 'rev-parse', 'main')
    git(repo, 'branch', 'task/feat', 'main')
    worktree = repo / '.worktrees' / 'feat'

    await task_branch_worktree(
        repo, branch='task/feat', worktree=worktree, files=FILES, message='Add feature',
    )

    assert git(worktree, 'rev-parse', '--abbrev-ref', 'HEAD') == 'task/feat'
    assert git(repo, 'rev-parse', 'task/feat^1') == main_tip
    assert set(git(repo, 'diff', '--name-only', 'main', 'task/feat').splitlines()) == set(FILES)


async def test_one_call_costs_exactly_the_pinned_spawns(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    repo = seed_repo(tmp_path / 'repo')
    spawns = count_git_spawns(monkeypatch)

    await task_branch_worktree(
        repo, branch='task/feat', worktree=repo / '.worktrees' / 'feat',
        files=FILES, message='Add feature',
    )

    assert SCENE_BRANCH_GIT_SPAWNS == 3
    assert spawns() == SCENE_BRANCH_GIT_SPAWNS


async def test_refuses_a_directory_that_is_not_a_repo_root_before_any_spawn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    not_a_repo = tmp_path / 'plain'
    not_a_repo.mkdir()
    spawns = count_git_spawns(monkeypatch)

    with pytest.raises(NonIsolatedGitRepoError):
        await task_branch_worktree(
            not_a_repo, branch='task/feat', worktree=not_a_repo / 'wt',
            files=FILES, message='Add feature',
        )

    assert spawns() == 0
