"""Real narrow merge-gate decisions over a seeded repo, for the remote narrow gate tests (task 14033).

:func:`seeded_decision` commits a change on top of a repo registering the ``pkg`` module of
``_narrow_gate_fixtures.py`` and asks ``verify.narrow_merge_gate_decision`` for its gate, so a
test handles the plan the dispatcher would really build rather than a hand-built one.
"""
from __future__ import annotations

import subprocess
from dataclasses import dataclass
from pathlib import Path

import pytest
from _git_fixtures import RepoSeed, seed_repo
from _narrow_gate_fixtures import REGISTERED_MODULE, scene_config_with_registry

from orchestrator.config import GitConfig, OrchestratorConfig
from orchestrator.narrow_gate_plan import NarrowGateDecision
from orchestrator.verify import narrow_merge_gate_decision

DOCS_CHANGE = {'docs/x.md': 'x\n'}
COMMENTS_CHANGE = {'pkg/src/pkg/mod.py': '"""Module."""\n# a comment\nx = 1\n'}


def git_config() -> GitConfig:
    return GitConfig(
        main_branch='main', branch_prefix='task/', remote='origin',
        worktree_dir='.worktrees', push_after_advance=False,
    )


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(
        ['git', '-c', 'user.name=t', '-c', 'user.email=t@t', *args],
        cwd=repo, check=True, capture_output=True, text=True,
    ).stdout.strip()


@dataclass(frozen=True)
class SeededDecision:
    """A narrow decision, the repo it was decided over, and the commits it spans."""

    decision: NarrowGateDecision
    config: OrchestratorConfig
    repo: Path
    base_sha: str
    merge_sha: str


async def seeded_decision(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: dict[str, str],
) -> SeededDecision:
    """The narrow merge gate's decision for *change* committed on the seeded repo's main."""
    repo = seed_repo(tmp_path / 'repo', RepoSeed(
        files=(('README.md', '# Test\n'), ('docs/a.md', 'a\n'), *REGISTERED_MODULE.items()),
        message='Initial commit',
    ))
    # The autouse config isolation pins ORCH_PROJECT_ROOT to tmp_path, which outranks the yaml's
    # project_root; module discovery must walk the repo.
    monkeypatch.setenv('ORCH_PROJECT_ROOT', str(repo))
    base = _git(repo, 'rev-parse', 'HEAD')
    for path, text in change.items():
        (repo / path).parent.mkdir(parents=True, exist_ok=True)
        (repo / path).write_text(text)
    _git(repo, 'add', '-A')
    _git(repo, 'commit', '-q', '-m', 'change')
    merge = _git(repo, 'rev-parse', 'HEAD')
    config = scene_config_with_registry(
        tmp_path / 'dark-factory-orchestrator.yaml', repo, git_config(),
        narrow_merge_gate={'enabled': True, 'docs_paths': ['docs/**']},
    )
    decision = await narrow_merge_gate_decision(repo, config, base_sha=base, merge_sha=merge)
    assert decision.resolution.is_narrow, decision
    return SeededDecision(decision, config, repo, base, merge)
