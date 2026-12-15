"""How an eval reader runs codex on the ChatGPT login (evals/chatgpt_login.py)."""

from __future__ import annotations

import subprocess
from pathlib import Path
from typing import Any

import pytest
from shared.cli_invoke import SubprocessResult

from orchestrator.evals.chatgpt_login import chatgpt_login_runner, init_empty_repo

pytestmark = pytest.mark.medium


class _RecordingRunner:
    def __init__(self) -> None:
        self.calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    async def __call__(self, cmd, cwd, env, **kwargs: Any) -> SubprocessResult:
        self.calls.append(((cmd, cwd, env), kwargs))
        return SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=0)


@pytest.mark.asyncio
async def test_chatgpt_login_runner_drops_only_the_codex_credentials_and_forwards_the_rest():
    inner = _RecordingRunner()
    env = {'OPENAI_API_KEY': 'k1', 'CODEX_API_KEY': 'k2', 'CODEX_ACCESS_TOKEN': 'k3', 'HOME': '/home/x'}

    await chatgpt_login_runner(inner)(
        ['codex', 'exec', '-'], Path('/w'), env, backend='codex', model='m', timeout_seconds=9.0, stdin_data=b'in',
    )

    ((cmd, cwd, forwarded), kwargs) = inner.calls[0]
    assert forwarded == {'HOME': '/home/x'}
    assert (cmd, cwd) == (['codex', 'exec', '-'], Path('/w'))
    assert kwargs == {'backend': 'codex', 'model': 'm', 'timeout_seconds': 9.0, 'stdin_data': b'in'}
    assert 'OPENAI_API_KEY' in env


@pytest.mark.asyncio
async def test_init_empty_repo_makes_a_commitless_git_repo(tmp_path):
    repo = tmp_path / 'x'
    repo.mkdir()

    await init_empty_repo(repo)

    inside = subprocess.run(
        ['git', '-C', str(repo), 'rev-parse', '--is-inside-work-tree'], capture_output=True, text=True, check=False,
    )
    head = subprocess.run(
        ['git', '-C', str(repo), 'rev-parse', '--verify', 'HEAD'], capture_output=True, text=True, check=False,
    )
    assert inside.stdout.strip() == 'true'
    assert head.returncode != 0


@pytest.mark.asyncio
async def test_init_empty_repo_raises_naming_the_dir_when_git_fails(tmp_path):
    not_a_dir = tmp_path / 'plain-file'
    not_a_dir.write_text('not a directory')

    with pytest.raises(RuntimeError, match='plain-file'):
        await init_empty_repo(not_a_dir)
