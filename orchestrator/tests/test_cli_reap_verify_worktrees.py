"""`orchestrator reap-verify-worktrees`: the hourly sweep of leaked remote-verify worktrees.

Driven end to end: a real git repo, a real yaml config, aged dirs and dead pgid
records on disk, and the real scripts/verify_host_hygiene.py run by the command.
Nothing is patched. The repo is built at ``tmp_path``, the project root the
autouse conftest.py::_isolate_orch_config pins, so the yaml agrees with it.
"""
from __future__ import annotations

import os
import time
from pathlib import Path

import pytest
import yaml
from _git_fixtures import RepoSeed, build_repo
from click.testing import CliRunner

from orchestrator.cli import main
from orchestrator.verify_cancel import pgid_file, write_pgid_file, write_worktree_path

pytestmark = pytest.mark.medium

NONEXISTENT_PID = 2 ** 22  # no process can hold this pid: it is at pid_max
STALE_HOURS = 30
RECLAIMED_PREFIX = 'merge-worktree\treclaimed\tstale\t'


def _repo(tmp_path: Path) -> Path:
    return build_repo(tmp_path, RepoSeed(files=(('README.md', 'seed\n'),), message='seed'))


def _config(tmp_path: Path, repo: Path, **extra: object) -> Path:
    config_file = tmp_path / 'dark-factory-orchestrator.yaml'
    config_file.write_text(yaml.safe_dump({'project_root': str(repo), **extra}))
    return config_file


def _aged_dir(path: Path, hours: float) -> Path:
    path.mkdir(parents=True)
    leftover = path / 'leftover.txt'
    leftover.write_text('x' * 4096)
    then = time.time() - hours * 3600
    for entry in (leftover, path):
        os.utime(entry, (then, then))
    return path


def _reap(config_file: Path):
    return CliRunner().invoke(main, ['reap-verify-worktrees', '--config', str(config_file)])


def _reclaimed_line_for(stdout: str, dead: Path) -> bool:
    return any(line.startswith(RECLAIMED_PREFIX) and line.endswith(str(dead))
               for line in stdout.splitlines())


def test_it_reclaims_only_stale_merge_worktrees_of_the_configured_project(tmp_path):
    repo = _repo(tmp_path)
    base = repo / '.worktrees'
    dead = _aged_dir(base / '_merge-0123abcd', STALE_HOURS)
    dead_real = Path(os.path.realpath(dead))
    record = pgid_file(base, 'req1')
    write_pgid_file(record, NONEXISTENT_PID)
    write_worktree_path(record, dead)
    young = _aged_dir(base / '_merge-89abcdef', 1)
    task_dir = _aged_dir(base / '1234', 30 * 24)
    warm_lane = _aged_dir(base / '_merge-verify', 30 * 24)

    result = _reap(_config(tmp_path, repo))

    assert result.exit_code == 0, (result.stdout, result.stderr)
    assert not dead.exists()
    for kept in (young, task_dir, warm_lane):
        assert kept.is_dir(), kept
    assert record.exists()
    assert record.with_name(record.name + '.worktree').exists()
    assert _reclaimed_line_for(result.stdout, dead_real), result.stdout


def test_it_sweeps_the_configured_worktree_dir(tmp_path):
    repo = _repo(tmp_path)
    moved = _aged_dir(repo / 'wt' / '_merge-0123abcd', STALE_HOURS)
    moved_real = Path(os.path.realpath(moved))
    default = _aged_dir(repo / '.worktrees' / '_merge-89abcdef', STALE_HOURS)

    result = _reap(_config(tmp_path, repo, git={'worktree_dir': 'wt'}))

    assert result.exit_code == 0, (result.stdout, result.stderr)
    assert not moved.exists()
    assert default.is_dir()
    assert _reclaimed_line_for(result.stdout, moved_real), result.stdout


def test_it_relays_the_tools_refusal(tmp_path):
    repo = _repo(tmp_path)
    store = repo / '.taskmaster' / 'tasks' / 'tasks.db'
    store.parent.mkdir(parents=True)
    store.touch()
    dead = _aged_dir(repo / '.worktrees' / '_merge-0123abcd', STALE_HOURS)

    result = _reap(_config(tmp_path, repo))

    assert result.exit_code == 2, (result.stdout, result.stderr)
    assert dead.is_dir()
    assert "orchestrator's project root" in result.stderr
