"""invoke_agent hands every backend's spawns the agent pytest recording env, and only when asked.

Driven through invoke_agent's public ``runner`` seam with a recording runner,
in the shapes of tests/test_invoke_runner.py: fake CLIs on PATH, an operator
HOME for zcode and mimo, and endpoint overrides for the backends that take them.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from _agent_cli_guard import BACKEND_BINARIES
from _agy_signin_fixture import provision_agy_signin
from _operator_home_fixture import OPERATOR_ENV_VARS, write_operator_home
from _zcode_fixture import BASE_URL as ZCODE_BASE_URL
from shared.agent_pytest_recording import RECORD_DIR_ENV, RECORDER_DIR
from shared.cli_result import SubprocessResult
from shared.testing_cli_runner import RecordingRunner, canned_claude_result, pin_claude_binary

from orchestrator.agents.invoke import invoke_agent

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

_MIMO_BASE_URL = 'https://token-plan-ams.xiaomimimo.com/anthropic'
_MIMO_SESSION_LIST = '[{"id": "ses-1"}]'
_NON_CLAUDE = ('codex', 'gemini', 'pi', 'zcode', 'mimo')
_VARIANTS = ('claude', 'claude-sandboxed', *_NON_CLAUDE)


@pytest.fixture(autouse=True)
def operator_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    for name in _NON_CLAUDE:
        executable = bin_dir / BACKEND_BINARIES[name]
        executable.write_text(f'#!{sys.executable} -I\n')
        executable.chmod(0o755)
    monkeypatch.setenv('PATH', f'{bin_dir}{os.pathsep}{os.environ["PATH"]}')
    monkeypatch.setenv('HOME', str(write_operator_home(tmp_path / 'operator')))
    monkeypatch.setenv('GIT_CONFIG_NOSYSTEM', '1')
    monkeypatch.delenv('GIT_CONFIG_COUNT', raising=False)
    for name in OPERATOR_ENV_VARS:
        monkeypatch.delenv(name, raising=False)
    provision_agy_signin(monkeypatch, tmp_path / 'antigravity')
    pin_claude_binary(monkeypatch, tmp_path)


@pytest.fixture
def worktree(tmp_path: Path) -> Path:
    wt = tmp_path / 'wt'
    wt.mkdir()
    (wt / 'README.md').write_text('fixture\n')
    return wt


def _runner(variant: str) -> RecordingRunner:
    if variant.startswith('claude'):
        return RecordingRunner(canned_claude_result())
    stdout = _MIMO_SESSION_LIST if variant == 'mimo' else 'plain-text-output'
    return RecordingRunner(SubprocessResult(stdout=stdout, stderr='', returncode=0, duration_ms=1))


def _endpoint_overrides(backend: str) -> dict[str, str] | None:
    base_url = {'zcode': ZCODE_BASE_URL, 'mimo': _MIMO_BASE_URL}.get(backend)
    if base_url is None:
        return None
    return {'ANTHROPIC_BASE_URL': base_url, 'ANTHROPIC_AUTH_TOKEN': 'k-secret'}


async def _invoke(variant: str, worktree: Path, tmp_path: Path, runner: RecordingRunner, **extra: Any) -> None:
    backend = 'claude' if variant.startswith('claude') else variant
    kwargs: dict[str, Any] = {
        'prompt': 'do step-1',
        'system_prompt': 'SYS',
        'cwd': worktree,
        'backend': backend,
        'sandbox_modules': ['lib'] if variant == 'claude-sandboxed' else None,
        'env_overrides': _endpoint_overrides(backend),
        'timeout_seconds': 30.0,
        'runner': runner,
        **extra,
    }
    if backend == 'claude':
        kwargs.update(session_id='s1', config_dir=tmp_path)
    else:
        kwargs['model'] = 'model-x'
    if variant != 'claude-sandboxed':
        await invoke_agent(**kwargs)
        return
    with (
        patch('orchestrator.agents.sandbox_dispatch.resolve_active_backend', return_value='bwrap'),
        patch('orchestrator.agents.sandbox_dispatch.wrap_command', side_effect=lambda cmd, *a, **k: cmd),
    ):
        await invoke_agent(**kwargs)


def _pythonpath_entries(env: dict[str, str]) -> list[str]:
    return env.get('PYTHONPATH', '').split(os.pathsep)


@pytest.mark.parametrize('variant', _VARIANTS)
async def test_every_spawn_carries_the_recording_env(variant: str, worktree: Path, tmp_path: Path) -> None:
    record_dir = tmp_path / 'record'
    runner = _runner(variant)

    await _invoke(variant, worktree, tmp_path, runner, pytest_record_dir=record_dir)

    assert runner.calls
    if variant == 'mimo':
        assert [call.cmd[1] for call in runner.calls] == ['run', 'session', 'export']
    for call in runner.calls:
        assert call.env[RECORD_DIR_ENV] == str(record_dir)
        assert str(RECORDER_DIR) in _pythonpath_entries(call.env)
        assert str(record_dir) in _pythonpath_entries(call.env)


@pytest.mark.parametrize('variant', _VARIANTS)
async def test_no_spawn_carries_it_unasked(variant: str, worktree: Path, tmp_path: Path) -> None:
    runner = _runner(variant)

    await _invoke(variant, worktree, tmp_path, runner)

    assert runner.calls
    for call in runner.calls:
        assert RECORD_DIR_ENV not in call.env
        assert str(RECORDER_DIR) not in _pythonpath_entries(call.env)


@pytest.mark.parametrize('variant', _VARIANTS)
async def test_recording_changes_nothing_but_the_env(variant: str, worktree: Path, tmp_path: Path) -> None:
    recorded = _runner(variant)
    unrecorded = _runner(variant)

    await _invoke(variant, worktree, tmp_path, recorded, pytest_record_dir=tmp_path / 'record')
    await _invoke(variant, worktree, tmp_path, unrecorded)

    assert len(recorded.calls) == len(unrecorded.calls)
    for with_recording, without_recording in zip(recorded.calls, unrecorded.calls, strict=True):
        assert set(with_recording.kw) == set(without_recording.kw)
        for name in ('backend', 'model'):
            assert with_recording.kw[name] == without_recording.kw[name]
        assert with_recording.kw.get('timeout_seconds') == without_recording.kw.get('timeout_seconds')
