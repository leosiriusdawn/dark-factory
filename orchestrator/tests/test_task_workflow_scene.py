"""Contract tests for ``_task_workflow_scene``: the scene's repository carries everything the orchestrator's own git commands need."""

from __future__ import annotations

from pathlib import Path

import pytest
from _task_workflow_scene import forked_task_workflow, scene_git, task_scene_config

from orchestrator.event_store import EventStore
from orchestrator.git_ops import GitOps

pytestmark = pytest.mark.medium

_IDENTITY_ENV = ('EMAIL', 'GIT_AUTHOR_NAME', 'GIT_AUTHOR_EMAIL', 'GIT_COMMITTER_NAME', 'GIT_COMMITTER_EMAIL')


def _mask_git_configuration_outside_the_repository(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    gitconfig = tmp_path / 'gitconfig'
    gitconfig.write_text('[user]\n\tuseConfigOnly = true\n')
    monkeypatch.setenv('GIT_CONFIG_GLOBAL', str(gitconfig))
    monkeypatch.setenv('GIT_CONFIG_SYSTEM', str(gitconfig))
    for name in _IDENTITY_ENV:
        monkeypatch.delenv(name, raising=False)


@pytest.mark.asyncio
async def test_a_forked_scene_rebases_onto_main_with_no_git_configuration_outside_its_repository(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    _mask_git_configuration_outside_the_repository(tmp_path, monkeypatch)
    config = task_scene_config(tmp_path)
    git_ops = GitOps(config.git, config.project_root)
    workflow = await forked_task_workflow(
        config, git_ops, EventStore(tmp_path / 'events.db', run_id='r'), monkeypatch,
    )
    assert workflow.worktree is not None

    assert await git_ops.rebase_onto_main(workflow.worktree) is True
    task_head = scene_git(workflow.worktree, 'rev-parse', 'HEAD')
    assert scene_git(config.project_root, 'merge-base', 'main', task_head) == scene_git(
        config.project_root, 'rev-parse', 'main',
    )
