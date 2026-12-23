"""The env a codex child is spawned with when a sandbox is requested, driven through invoke_agent(backend='codex')."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock

import pytest
from shared.cli_result import SubprocessResult

from orchestrator.agents import sandbox_dispatch
from orchestrator.agents.invoke import invoke_agent

_SQLITE_VARS = ('CODEX_SQLITE_HOME', 'SQLITE_TMPDIR')


def _runner() -> AsyncMock:
    return AsyncMock(return_value=SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=1))


async def _spawned_env(cwd: Path, sandbox_modules: list[str] | None) -> dict[str, str]:
    run = _runner()
    await invoke_agent(
        prompt='p', system_prompt='s', cwd=cwd, model='gpt-6-astra', backend='codex',
        sandbox_modules=sandbox_modules, runner=run,
    )
    return run.call_args.args[2]


@pytest.mark.asyncio
class TestCodexSandboxEnv:
    async def test_a_sandboxed_codex_keeps_its_sqlite_state_and_temp_in_the_worktree_task_dir(
        self, tmp_path: Path,
    ):
        sandbox_dispatch.set_backend('none')

        env = await _spawned_env(tmp_path, [])

        expected = str(tmp_path / '.task' / 'codex-sqlite')
        assert env['CODEX_SQLITE_HOME'] == expected
        assert env['SQLITE_TMPDIR'] == expected

    async def test_an_unsandboxed_codex_keeps_codexs_default_sqlite_home(
        self, tmp_path: Path, monkeypatch,
    ):
        for var in _SQLITE_VARS:
            monkeypatch.delenv(var, raising=False)

        env = await _spawned_env(tmp_path, None)

        assert not set(_SQLITE_VARS) & env.keys()
