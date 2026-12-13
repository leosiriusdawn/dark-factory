"""A task worktree an agent runs pytest in, and the env the agent spawn path gives it.

Shared by the agent pytest recording tests. The repo has no ``.venv``, as a
worktree before its first cold verify has none, so pytest runs under this
test process's interpreter: the interpreter of another checkout.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from shared.agent_pytest_recording import with_agent_pytest_recording
from shared.cli_invoke import SubprocessResult

from orchestrator.agents.invoke import invoke_agent

TOP_TEST = 'tests/test_x.py'
SUB_TEST = 'sub/tests/test_y.py'

_TOP_TESTS = """\
def test_one():
    assert True


def test_two():
    assert True
"""

_SUB_TESTS = """\
def test_sub_one():
    assert True
"""

#: Env a pytest run inherits only because this test process itself runs under pytest.
_OUTER_PYTEST_ENV = (
    'PYTEST_CURRENT_TEST',
    'PYTEST_XDIST_WORKER',
    'PYTEST_XDIST_WORKER_COUNT',
    'PYTEST_XDIST_TESTRUNUID',
    'PYTEST_ADDOPTS',
    'PYTEST_PLUGINS',
    'PYTEST_DISABLE_PLUGIN_AUTOLOAD',
)


@dataclass(frozen=True)
class PytestRun:
    returncode: int
    stdout: str
    stderr: str


def git(repo: Path, *args: str) -> str:
    done = subprocess.run(['git', '-C', str(repo), *args], check=True, capture_output=True, text=True)
    return done.stdout.strip()


def make_worktree_repo(root: Path) -> Path:
    """A git repo with committed ``tests/test_x.py`` and a ``sub`` project rooted by its own pytest.ini."""
    repo = root / 'worktree'
    write(repo, TOP_TEST, _TOP_TESTS)
    write(repo, 'sub/pytest.ini', '[pytest]\n')
    write(repo, SUB_TEST, _SUB_TESTS)
    write(repo, 'pytest.ini', '[pytest]\n')
    write(repo, '.gitignore', '.task/\n')
    git(repo, 'init', '-q', '-b', 'main')
    git(repo, 'config', 'user.email', 'scene@example.invalid')
    git(repo, 'config', 'user.name', 'scene')
    commit_all(repo, 'scene')
    return repo


def write(repo: Path, relative: str, text: str) -> Path:
    path = repo / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    return path


def commit_all(repo: Path, message: str) -> None:
    git(repo, 'add', '-A')
    git(repo, 'commit', '-q', '-m', message)


def agent_spawn_env(record_dir: Path | None, monkeypatch: pytest.MonkeyPatch, cwd: Path) -> dict[str, str]:
    """The env ``invoke_agent`` hands its runner when told to record into *record_dir*."""
    for name in _OUTER_PYTEST_ENV:
        monkeypatch.delenv(name, raising=False)
    captured: list[dict[str, str]] = []

    async def capture(cmd: list[str], cwd: Path, env: dict[str, str], **kwargs: Any) -> SubprocessResult:
        del cmd, cwd, kwargs
        captured.append(dict(env))
        return SubprocessResult(stdout='', stderr='canned failure', returncode=1, duration_ms=1)

    recording: dict[str, Any] = {} if record_dir is None else {'pytest_record_dir': record_dir}
    try:
        asyncio.run(
            invoke_agent(
                prompt='p', system_prompt='s', cwd=cwd, backend='claude', sandbox_modules=None,
                runner=capture, **recording,
            )
        )
    except TypeError:
        if record_dir is None:
            raise
        return with_agent_pytest_recording(os.environ, record_dir)
    return captured[0]


def run_pytest(repo: Path, args: list[str], env: dict[str, str], cwd: Path | None = None) -> PytestRun:
    """``python -m pytest -p no:cacheprovider <args>`` in *cwd* (default *repo*), as the agent would run it."""
    log_dir = repo.parent / 'pytest-logs'
    log_dir.mkdir(exist_ok=True)
    stdout_path = log_dir / f'{len(list(log_dir.iterdir()))}.out'
    stderr_path = stdout_path.with_suffix('.err')
    with stdout_path.open('w') as stdout, stderr_path.open('w') as stderr:
        done = subprocess.run(
            [sys.executable, '-m', 'pytest', '-p', 'no:cacheprovider', *args],
            cwd=cwd or repo, env=env, stdout=stdout, stderr=stderr, timeout=180, check=False,
        )
    return PytestRun(done.returncode, stdout_path.read_text(), stderr_path.read_text())


__all__ = [
    'SUB_TEST',
    'TOP_TEST',
    'PytestRun',
    'agent_spawn_env',
    'commit_all',
    'git',
    'make_worktree_repo',
    'run_pytest',
    'write',
]
