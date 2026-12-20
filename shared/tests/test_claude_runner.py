"""Tests for shared.claude_runner's invocation wiring: how invoke_claude_agent builds, routes and hands over one claude invocation."""

from __future__ import annotations

import asyncio
import fcntl
import hashlib
import json
import logging
import os
import sys
import tempfile
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from shared.claude_runner import (
    TranscriptWatch,
    _cpu_priority_prefix,
    _materialize_stdin,
    invoke_claude_agent,
    run_cli_subprocess,
)
from shared.cli_result import SubprocessResult
from shared.testing_cli_runner import RecordingRunner, canned_claude_result, pin_claude_binary
from shared.testing_stdin import (
    STDIN_DIGEST_STUB,
    STDIN_STARVATION_STUB,
    make_starving_exec,
)
from shared.vllm_bridge_route import VLLM_BRIDGE_ENV, BridgeSettings, bridge_off_env

pytestmark = pytest.mark.medium


# ── ARG_MAX protection ─────────────────────────────────────────────────


def _successful_json_output(**overrides):
    data = {
        'result': 'ok',
        'subtype': 'success',
        'cost_usd': 0.01,
        'duration_ms': 100,
        'num_turns': 1,
        'session_id': 'sess-test',
    }
    data.update(overrides)
    return json.dumps(data)


@pytest.mark.asyncio
class TestLargePayloadHandling:
    """Verify system prompt and user prompt bypass CLI args to avoid ARG_MAX."""

    async def test_system_prompt_uses_temp_file(self, tmp_path):
        """System prompt is written to a temp file via --system-prompt-file, not inline."""
        captured_cmd = []

        async def fake_exec(*args, **kwargs):
            captured_cmd.extend(args)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(
                _successful_json_output().encode(),
                b'',
            ))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='You are a test assistant.',
                cwd=tmp_path,
            )

        # --system-prompt-file should appear, --system-prompt (with inline value) should not
        assert '--system-prompt-file' in captured_cmd
        assert '--system-prompt' not in captured_cmd

        # The file path argument should follow --system-prompt-file
        idx = captured_cmd.index('--system-prompt-file')
        file_path = captured_cmd[idx + 1]
        # File should be cleaned up after invocation
        assert not Path(file_path).exists(), 'Temp system prompt file was not cleaned up'

    async def test_prompt_sent_via_stdin_not_args(self, tmp_path):
        """User prompt is delivered on stdin, not passed as a CLI argument."""
        captured_cmd = []
        captured_kwargs = {}
        # Read the payload INSIDE the fake: run_cli_subprocess closes the parent's
        # handle the moment create_subprocess_exec returns (that close is what
        # gives the child its EOF), so it is unreadable by the time the
        # assertions below run.
        stdin_seen: dict = {}

        async def fake_exec(*args, **kwargs):
            captured_cmd.extend(args)
            captured_kwargs.update(kwargs)
            stdin_arg = kwargs.get('stdin')
            stdin_seen['is_pipe'] = stdin_arg == asyncio.subprocess.PIPE
            # `is not None` is what narrows for the type checker; hasattr alone
            # leaves the None arm live on kwargs.get()'s `Any | None`.
            if stdin_arg is not None and hasattr(stdin_arg, 'read'):
                stdin_seen['is_file'] = True
                stdin_seen['pos'] = stdin_arg.tell()
                stdin_arg.seek(0)
                stdin_seen['payload'] = stdin_arg.read()
            else:
                stdin_seen['is_file'] = False
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(
                _successful_json_output().encode(),
                b'',
            ))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        prompt_text = 'This is the user prompt for testing'
        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await invoke_claude_agent(
                prompt=prompt_text,
                system_prompt='sys',
                cwd=tmp_path,
            )

        # Prompt text must NOT appear in any command argument
        for arg in captured_cmd:
            assert prompt_text not in str(arg), (
                f'Prompt text found in cmd arg: {arg!r}'
            )

        # stdin is a pre-materialized file object, NOT a PIPE (task 3147): the
        # payload must already be readable by the kernel at execve, so a
        # stalled event loop cannot cost the child its prompt.
        assert not stdin_seen['is_pipe'], (
            'stdin is a bare PIPE — the prompt would be written by the event '
            'loop after execve, reopening the task-3147 starvation race'
        )
        assert stdin_seen['is_file'], (
            f'stdin is not a readable file object: {captured_kwargs.get("stdin")!r}'
        )
        assert stdin_seen['pos'] == 0, 'pre-materialized stdin is not rewound to 0'
        assert stdin_seen['payload'] == prompt_text.encode()

    async def test_temp_files_cleaned_up_on_error(self, tmp_path):
        """Temp files are cleaned up even when subprocess raises."""
        created_files = []
        original_mkstemp = __import__('tempfile').mkstemp

        def tracking_mkstemp(**kwargs):
            fd, path = original_mkstemp(**kwargs)
            created_files.append(path)
            return fd, path

        async def failing_exec(*args, **kwargs):
            raise RuntimeError('Simulated subprocess failure')

        with (
            patch('shared.claude_runner.tempfile.mkstemp', side_effect=tracking_mkstemp),
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=failing_exec),
            pytest.raises(RuntimeError, match='Simulated subprocess failure'),
        ):
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
            )

        # All temp files should be cleaned up
        assert len(created_files) >= 1, 'Expected at least 1 temp file (system prompt)'
        for f in created_files:
            assert not Path(f).exists(), f'Temp file not cleaned up: {f}'

    async def test_large_payload_no_arg_exceeds_max_strlen(self, tmp_path):
        """260KB system prompt + 260KB user prompt: no CLI arg exceeds MAX_ARG_STRLEN."""
        MAX_ARG_STRLEN = 131072  # 128KB, Linux per-argument limit

        captured_cmd = []
        # Read the pre-materialized stdin INSIDE the fake — run_cli_subprocess
        # closes the parent's handle as soon as create_subprocess_exec returns.
        captured_stdin_payload = []

        async def fake_exec(*args, **kwargs):
            captured_cmd.extend(args)
            stdin_arg = kwargs.get('stdin')
            assert stdin_arg is not None and hasattr(stdin_arg, 'read'), (
                f'expected a pre-materialized stdin file object, got {stdin_arg!r}'
            )
            stdin_arg.seek(0)
            captured_stdin_payload.append(stdin_arg.read())
            proc = MagicMock()

            async def fake_communicate(input=None):
                return (_successful_json_output().encode(), b'')

            proc.communicate = fake_communicate
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        large_system = 'S' * 260_000
        large_prompt = 'P' * 260_000

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await invoke_claude_agent(
                prompt=large_prompt,
                system_prompt=large_system,
                cwd=tmp_path,
            )

        # No individual CLI argument should exceed MAX_ARG_STRLEN
        for arg in captured_cmd:
            assert len(str(arg).encode()) <= MAX_ARG_STRLEN, (
                f'CLI arg exceeds MAX_ARG_STRLEN ({len(str(arg).encode())} bytes): {str(arg)[:100]}...'
            )

        # The large prompt should arrive via stdin, not args.  260 KB is
        # load-bearing: it is >4x the 65536-byte default pipe capacity, so this
        # also proves the task-3147 pre-materialization is not silently
        # capacity-bounded the way a pre-filled os.pipe() fix would be.
        assert len(captured_stdin_payload) == 1
        assert captured_stdin_payload[0] == large_prompt.encode()

    async def test_resume_still_passes_system_prompt_file(self, tmp_path):
        """When resuming a session, --system-prompt-file is STILL used (task 3983).

        The system prompt is a process-invocation parameter the session does not
        carry, so a resumed invocation that omitted it ran under the stock Claude
        Code prompt with no role charter.  The resume path therefore writes the
        prompt to a temp file just like the fresh path — and that new temp file
        must be swept by the same cleanup the fresh path relies on.
        """
        captured_cmd = []
        captured_sysprompt = []

        async def fake_exec(*args, **kwargs):
            captured_cmd.extend(args)
            # Read the sysprompt file HERE — spawn time is the only moment it is
            # guaranteed to exist; _invoke_claude's `finally` unlinks it as soon
            # as the call returns.
            if '--system-prompt-file' in args:
                idx = args.index('--system-prompt-file')
                captured_sysprompt.append(Path(args[idx + 1]).read_text())
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(
                _successful_json_output().encode(),
                b'',
            ))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await invoke_claude_agent(
                prompt='continue',
                system_prompt='You are a resumed role agent.',
                cwd=tmp_path,
                resume_session_id='sess-abc',
            )

        assert '--resume' in captured_cmd
        assert '--system-prompt-file' in captured_cmd
        # The inline form must still never appear (ARG_MAX).
        assert '--system-prompt' not in captured_cmd
        assert captured_sysprompt == ['You are a resumed role agent.']

        # The newly-created resume temp file is swept by the existing cleanup.
        idx = captured_cmd.index('--system-prompt-file')
        file_path = captured_cmd[idx + 1]
        assert not Path(file_path).exists(), 'Temp system prompt file was not cleaned up'

    async def test_resume_carries_the_current_system_prompt(self, tmp_path):
        """A resume runs under the CURRENT system prompt, not the original one.

        This is the one caller-visible SEMANTIC consequence of task 3983, and it
        only shows up when the two invocations differ: charter A opens the
        session, charter B resumes it, and B is what reaches the process.  The
        prompt is a process-invocation parameter the session does not carry, so
        there is nothing to replay — whatever the resuming caller passes NOW is
        the charter in force.

        That matters because real call sites re-resolve the prompt at resume
        time rather than passing a constant: `workflow._resolve_role_system_prompt(
        role, model)` is a model-keyed PromptArtifactStore lookup, and recon
        Stage 2 builds its prompt from `project_id`.  A crash-recovery resume
        that re-resolves to a different model therefore legitimately swaps the
        charter mid-transcript.  `build_claude_argv` documents this as the
        intended semantics; this test holds it.
        """
        captured_sysprompts: list[str] = []

        async def fake_exec(*args, **kwargs):
            # Read at spawn time — the only moment the temp file exists, since
            # _invoke_claude's `finally` unlinks it as soon as the call returns.
            idx = args.index('--system-prompt-file')
            captured_sysprompts.append(Path(args[idx + 1]).read_text())
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(
                _successful_json_output().encode(),
                b'',
            ))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await invoke_claude_agent(
                prompt='start',
                system_prompt='charter A',
                cwd=tmp_path,
                session_id='sess-abc',
            )
            await invoke_claude_agent(
                prompt='continue',
                system_prompt='charter B',
                cwd=tmp_path,
                resume_session_id='sess-abc',
            )

        assert captured_sysprompts == ['charter A', 'charter B'], (
            'the resumed process must receive the prompt supplied at RESUME time'
        )


# ── session_id preallocation (crash-recovery resume) ──────────────────


@pytest.mark.asyncio
class TestSessionIdPreallocation:
    """Pre-allocated session UUIDs let crash recovery resume the same session."""

    async def _run_with_capture(self, tmp_path, **kwargs):
        captured_cmd: list = []

        async def fake_exec(*args, **kw):
            captured_cmd.extend(args)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(
                _successful_json_output().encode(),
                b'',
            ))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await invoke_claude_agent(
                prompt='hi', system_prompt='sys', cwd=tmp_path, **kwargs,
            )
        return captured_cmd

    async def test_session_id_emits_flag(self, tmp_path):
        """When session_id is set and resume_session_id is not, --session-id <uuid> appears."""
        cmd = await self._run_with_capture(tmp_path, session_id='uuid-fresh')
        assert '--session-id' in cmd
        idx = cmd.index('--session-id')
        assert cmd[idx + 1] == 'uuid-fresh'
        assert '--resume' not in cmd

    async def test_resume_wins_over_session_id(self, tmp_path):
        """When both resume_session_id and session_id are set, --resume wins."""
        cmd = await self._run_with_capture(
            tmp_path, session_id='uuid-fresh', resume_session_id='uuid-resume',
        )
        assert '--resume' in cmd
        idx = cmd.index('--resume')
        assert cmd[idx + 1] == 'uuid-resume'
        # --session-id and --resume are mutually exclusive at the CLI level
        assert '--session-id' not in cmd

    async def test_no_flag_when_unset(self, tmp_path):
        """Without session_id, neither --session-id nor --resume appears."""
        cmd = await self._run_with_capture(tmp_path)
        assert '--session-id' not in cmd
        assert '--resume' not in cmd


# ── env_overrides plumbing ────────────────────────────────────────────


@pytest.mark.asyncio
class TestEnvOverrides:
    """Verify env_overrides are merged into the subprocess env without mutating os.environ."""

    async def test_env_overrides_merged_into_subprocess_env(self, tmp_path):
        """env_overrides keys appear in the env dict passed to create_subprocess_exec.

        When ANTHROPIC_BASE_URL is present, the bridge is started and the URL in
        the subprocess env is the bridge's local URL (not the raw upstream value).
        Other overrides are merged verbatim.
        """
        captured_kwargs = {}

        async def fake_exec(*args, **kwargs):
            captured_kwargs.update(kwargs)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(
                _successful_json_output().encode(),
                b'',
            ))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        overrides = {
            'ANTHROPIC_BASE_URL': 'http://vllm:8000/v1',
            'ANTHROPIC_API_KEY': 'dummy',
            'ANTHROPIC_DEFAULT_SONNET_MODEL': 'Qwen/Qwen3-Coder-Next',
        }

        MockVllmBridge, mock_bridge = _make_mock_bridge('http://127.0.0.1:54321')

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec),
            patch('shared.claude_runner.VllmBridge', MockVllmBridge),
        ):
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
                env_overrides=overrides,
            )

        env = captured_kwargs['env']
        # ANTHROPIC_BASE_URL is rewritten to the bridge's local URL
        assert env['ANTHROPIC_BASE_URL'] == 'http://127.0.0.1:54321'
        assert env['ANTHROPIC_API_KEY'] == 'dummy'
        assert env['ANTHROPIC_DEFAULT_SONNET_MODEL'] == 'Qwen/Qwen3-Coder-Next'

    async def test_env_overrides_do_not_mutate_os_environ(self, tmp_path):
        """Passing env_overrides must not modify the calling process's os.environ."""
        captured_kwargs = {}

        async def fake_exec(*args, **kwargs):
            captured_kwargs.update(kwargs)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(
                _successful_json_output().encode(),
                b'',
            ))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        sentinel_key = '_TEST_ENV_OVERRIDE_SENTINEL'
        assert sentinel_key not in os.environ, 'Sentinel already in os.environ — test precondition violated'

        overrides = {sentinel_key: 'should-not-leak'}

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
                env_overrides=overrides,
            )

        # The override must reach the subprocess env
        assert captured_kwargs['env'][sentinel_key] == 'should-not-leak'
        # But must NOT leak into os.environ
        assert sentinel_key not in os.environ

    async def test_env_overrides_none_is_harmless(self, tmp_path):
        """env_overrides=None (default) produces a valid subprocess env."""
        captured_kwargs = {}

        async def fake_exec(*args, **kwargs):
            captured_kwargs.update(kwargs)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(
                _successful_json_output().encode(),
                b'',
            ))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
                env_overrides=None,
            )

        # Should still have an env dict (base os.environ minus ANTHROPIC_API_KEY)
        assert isinstance(captured_kwargs['env'], dict)
        assert len(captured_kwargs['env']) > 0


# ── spawn_env plumbing ────────────────────────────────────────────


@pytest.mark.asyncio
class TestSpawnEnv:
    """Verify spawn_env (CLAUDE_SPAWN_*) is merged into the subprocess env."""

    @pytest.fixture(autouse=True)
    def _hermetic_spawn_env(self, monkeypatch):
        """Strip any ambient CLAUDE_SPAWN_* vars before each test.

        invoke_claude_agent seeds the child env from os.environ, so this
        class's "no CLAUDE_SPAWN_* leaks" assertions only hold in a clean
        ambient environment. That never holds when the suite is run from
        inside an orchestrator-spawned agent's own shell (which exports
        CLAUDE_SPAWN_ROLE/PROJECT/PARENT_ID/TASK_ID for the agent it drives),
        as opposed to a clean CI/dev shell. Delete them here so the class is
        hermetic regardless of who runs it; monkeypatch restores them after.
        Tests that need specific CLAUDE_SPAWN_* values set their own via
        spawn_env or patch.dict, which run after this fixture.
        """
        for key in [k for k in os.environ if k.startswith('CLAUDE_SPAWN_')]:
            monkeypatch.delenv(key, raising=False)

    async def test_spawn_env_merged_into_subprocess_env(self, tmp_path):
        """spawn_env keys appear verbatim in the env dict passed to create_subprocess_exec."""
        captured_kwargs = {}

        async def fake_exec(*args, **kwargs):
            captured_kwargs.update(kwargs)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(
                _successful_json_output().encode(),
                b'',
            ))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        spawn_env = {
            'CLAUDE_SPAWN_PARENT_ID': '2512-abcd1234',
            'CLAUDE_SPAWN_ROLE': 'implementer',
            'CLAUDE_SPAWN_PROJECT': 'dark_factory',
            'CLAUDE_SPAWN_TASK_ID': '2512',
        }

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
                spawn_env=spawn_env,
            )

        env = captured_kwargs['env']
        assert env['CLAUDE_SPAWN_PARENT_ID'] == '2512-abcd1234'
        assert env['CLAUDE_SPAWN_ROLE'] == 'implementer'
        assert env['CLAUDE_SPAWN_PROJECT'] == 'dark_factory'
        assert env['CLAUDE_SPAWN_TASK_ID'] == '2512'

    async def test_spawn_env_empty_value_not_written(self, tmp_path):
        """A spawn_env key with an empty-string value is not injected into the subprocess env."""
        captured_kwargs = {}

        async def fake_exec(*args, **kwargs):
            captured_kwargs.update(kwargs)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(
                _successful_json_output().encode(),
                b'',
            ))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        spawn_env = {
            'CLAUDE_SPAWN_PARENT_ID': '',
            'CLAUDE_SPAWN_ROLE': 'implementer',
        }

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
                spawn_env=spawn_env,
            )

        env = captured_kwargs['env']
        assert 'CLAUDE_SPAWN_PARENT_ID' not in env
        assert env['CLAUDE_SPAWN_ROLE'] == 'implementer'

    async def test_spawn_env_none_is_harmless(self, tmp_path):
        """spawn_env=None (default) produces a valid subprocess env with no CLAUDE_SPAWN_* keys."""
        captured_kwargs = {}

        async def fake_exec(*args, **kwargs):
            captured_kwargs.update(kwargs)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(
                _successful_json_output().encode(),
                b'',
            ))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
                spawn_env=None,
            )

        env = captured_kwargs['env']
        assert isinstance(env, dict)
        assert not any(k.startswith('CLAUDE_SPAWN_') for k in env)

    async def test_spawn_env_does_not_mutate_os_environ(self, tmp_path):
        """Passing spawn_env must not modify the calling process's os.environ."""
        captured_kwargs = {}

        async def fake_exec(*args, **kwargs):
            captured_kwargs.update(kwargs)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(
                _successful_json_output().encode(),
                b'',
            ))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        sentinel_key = 'CLAUDE_SPAWN_TASK_ID'
        assert sentinel_key not in os.environ, 'Sentinel already in os.environ — test precondition violated'

        spawn_env = {sentinel_key: '2512'}

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
                spawn_env=spawn_env,
            )

        assert captured_kwargs['env'][sentinel_key] == '2512'
        assert sentinel_key not in os.environ

    async def test_spawn_env_scrubs_inherited_session_id_and_launcher_pid(self, tmp_path):
        """An inherited CLAUDE_SPAWN_SESSION_ID/CLAUDE_SPAWN_LAUNCHER_PID (e.g.
        this process itself was fleet-spawned) must not leak into a child's
        subprocess env when spawn_env is provided.

        session_hooks.hook_session_slug prefers CLAUDE_SPAWN_SESSION_ID
        outright over reconstructing from ROLE/PROJECT/TASK_ID -- the branch
        Workflow._build_spawn_env's CLAUDE_SPAWN_PARENT_ID reconstruction
        depends on -- so an inherited value must be actively scrubbed, not
        merely left to the truthy-value filter (which only guards *empty*
        values, not populated ones inherited from os.environ).
        """
        captured_kwargs = {}

        async def fake_exec(*args, **kwargs):
            captured_kwargs.update(kwargs)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(
                _successful_json_output().encode(),
                b'',
            ))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        spawn_env = {
            'CLAUDE_SPAWN_ROLE': 'implementer',
            'CLAUDE_SPAWN_PARENT_ID': '2512-abcd1234',
        }
        inherited = {
            'CLAUDE_SPAWN_SESSION_ID': 'inherited-launching-slug',
            'CLAUDE_SPAWN_LAUNCHER_PID': '99999',
        }

        with (
            patch.dict(os.environ, inherited),
            patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec),
        ):
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
                spawn_env=spawn_env,
            )

        env = captured_kwargs['env']
        assert 'CLAUDE_SPAWN_SESSION_ID' not in env
        assert 'CLAUDE_SPAWN_LAUNCHER_PID' not in env
        assert env['CLAUDE_SPAWN_ROLE'] == 'implementer'

    async def test_spawn_env_overrides_env_overrides_for_same_key(self, tmp_path):
        """spawn_env is merged AFTER env_overrides, so a spawn-identity value
        wins over any same-named key an env_overrides caller supplied --
        exercises the precedence the invoke_claude_agent/_invoke_claude
        docstrings document but which no test previously covered."""
        captured_kwargs = {}

        async def fake_exec(*args, **kwargs):
            captured_kwargs.update(kwargs)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(
                _successful_json_output().encode(),
                b'',
            ))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
                env_overrides={'CLAUDE_SPAWN_ROLE': 'x'},
                spawn_env={'CLAUDE_SPAWN_ROLE': 'implementer'},
            )

        env = captured_kwargs['env']
        assert env['CLAUDE_SPAWN_ROLE'] == 'implementer'


# ── VllmBridge activation tests ──────────────────────────────────────────────


def _make_mock_bridge(url: str = 'http://127.0.0.1:54321'):
    """Return a (MockClass, mock_instance) pair for patching VllmBridge."""
    mock_instance = MagicMock()
    mock_instance.start = AsyncMock()
    mock_instance.stop = AsyncMock()
    mock_instance.url = url
    MockClass = MagicMock(return_value=mock_instance)
    return MockClass, mock_instance


def _make_fake_exec(captured_kwargs: dict):
    """Return a fake create_subprocess_exec that records env kwargs."""
    async def fake_exec(*args, **kwargs):
        captured_kwargs.update(kwargs)
        proc = MagicMock()
        proc.communicate = AsyncMock(return_value=(
            _successful_json_output().encode(),
            b'',
        ))
        proc.returncode = 0
        proc.terminate = MagicMock()
        proc.kill = MagicMock()
        proc.wait = AsyncMock()
        return proc
    return fake_exec


@pytest.mark.asyncio
class TestVllmBridgeActivation:
    """VllmBridge is started transparently when env_overrides contains ANTHROPIC_BASE_URL."""

    async def test_starts_bridge_when_base_url_present(self, tmp_path):
        """Bridge is constructed with upstream_url, started, and env is rewritten to bridge URL."""
        captured_kwargs: dict = {}
        MockVllmBridge, mock_bridge = _make_mock_bridge('http://127.0.0.1:54321')

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec',
                  side_effect=_make_fake_exec(captured_kwargs)),
            patch('shared.claude_runner.VllmBridge', MockVllmBridge, create=True),
        ):
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
                env_overrides={'ANTHROPIC_BASE_URL': 'http://upstream:8000'},
            )

        # Bridge constructed with upstream URL
        MockVllmBridge.assert_called_once_with(upstream_url='http://upstream:8000')
        # start() awaited exactly once
        mock_bridge.start.assert_awaited_once()
        # subprocess env has bridge URL, not original upstream URL
        assert captured_kwargs['env']['ANTHROPIC_BASE_URL'] == 'http://127.0.0.1:54321'

    async def test_does_not_start_bridge_when_base_url_absent(self, tmp_path):
        """Bridge is NOT instantiated when env_overrides lacks ANTHROPIC_BASE_URL."""
        MockVllmBridge, _ = _make_mock_bridge()
        captured_kwargs: dict = {}

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec',
                  side_effect=_make_fake_exec(captured_kwargs)),
            patch('shared.claude_runner.VllmBridge', MockVllmBridge, create=True),
        ):
            # No ANTHROPIC_BASE_URL in overrides
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
                env_overrides={'FOO': 'bar'},
            )
            # No env_overrides at all
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
                env_overrides=None,
            )

        # Bridge was never instantiated
        MockVllmBridge.assert_not_called()

    async def test_stops_bridge_on_success(self, tmp_path):
        """bridge.stop() is awaited after a successful subprocess invocation."""
        call_order: list[str] = []
        captured_kwargs: dict = {}

        mock_instance = MagicMock()

        async def mock_start():
            call_order.append('start')

        async def mock_stop():
            call_order.append('stop')

        mock_instance.start = mock_start
        mock_instance.stop = mock_stop
        mock_instance.url = 'http://127.0.0.1:54321'
        MockVllmBridge = MagicMock(return_value=mock_instance)

        async def fake_exec_recording(*args, **kwargs):
            captured_kwargs.update(kwargs)
            call_order.append('exec')
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(
                _successful_json_output().encode(),
                b'',
            ))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec',
                  side_effect=fake_exec_recording),
            patch('shared.claude_runner.VllmBridge', MockVllmBridge, create=True),
        ):
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
                env_overrides={'ANTHROPIC_BASE_URL': 'http://upstream:8000'},
            )

        assert 'start' in call_order
        assert 'stop' in call_order
        # start before exec, stop after exec
        assert call_order.index('start') < call_order.index('exec')
        assert call_order.index('exec') < call_order.index('stop')

    async def test_stops_bridge_on_subprocess_exception(self, tmp_path):
        """bridge.stop() is awaited even when the subprocess raises."""
        MockVllmBridge, mock_bridge = _make_mock_bridge()

        async def fake_exec_raises(*args, **kwargs):
            raise RuntimeError('subprocess failed')

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec',
                  side_effect=fake_exec_raises),
            patch('shared.claude_runner.VllmBridge', MockVllmBridge, create=True),
            pytest.raises(RuntimeError, match='subprocess failed'),
        ):
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
                env_overrides={'ANTHROPIC_BASE_URL': 'http://upstream:8000'},
            )

        # stop() awaited exactly once despite the exception
        mock_bridge.stop.assert_awaited_once()

    async def test_stops_bridge_when_start_raises(self, tmp_path):
        """bridge.stop() is awaited in the finally clause even when bridge.start() raises."""
        # Construct a bridge mock whose start() raises mid-way through initialisation
        mock_instance = MagicMock()
        mock_instance.start = AsyncMock(side_effect=RuntimeError('partial init failure'))
        mock_instance.stop = AsyncMock()
        mock_instance.url = 'http://127.0.0.1:54321'
        MockVllmBridge = MagicMock(return_value=mock_instance)

        # fake_exec must NEVER be reached because start() raises before the subprocess call
        captured_kwargs: dict = {}

        with (
            patch('shared.claude_runner.asyncio.create_subprocess_exec',
                  side_effect=_make_fake_exec(captured_kwargs)),
            patch('shared.claude_runner.VllmBridge', MockVllmBridge, create=True),
            pytest.raises(RuntimeError, match='partial init failure'),
        ):
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
                env_overrides={'ANTHROPIC_BASE_URL': 'http://upstream:8000'},
            )

        # Bridge WAS constructed with the upstream URL
        MockVllmBridge.assert_called_once_with(upstream_url='http://upstream:8000')
        # start() was attempted exactly once
        mock_instance.start.assert_awaited_once()
        # stop() was called by the finally clause despite the start failure
        mock_instance.stop.assert_awaited_once()
        # subprocess was never reached (start raised before run_cli_subprocess)
        assert not captured_kwargs


@pytest.mark.asyncio
class TestVllmBridgeRouting:
    """Whether the child reaches its ANTHROPIC_BASE_URL through the bridge, and what AgentResult records."""

    async def test_an_endpoint_marked_bridge_off_is_reached_directly(self, tmp_path, monkeypatch):
        pin_claude_binary(monkeypatch, tmp_path)
        runner = RecordingRunner(canned_claude_result())

        result = await invoke_claude_agent(
            prompt='hello',
            system_prompt='sys',
            cwd=tmp_path,
            env_overrides={
                'ANTHROPIC_BASE_URL': 'https://vendor.invalid/anthropic',
                'ANTHROPIC_AUTH_TOKEN': 'k',
                **bridge_off_env(),
            },
            runner=runner,
        )

        [spawn] = runner.calls
        assert spawn.env['ANTHROPIC_BASE_URL'] == 'https://vendor.invalid/anthropic'
        assert result.bridge_settings is None

    async def test_a_bridged_endpoint_records_the_bridge_settings(self, tmp_path, monkeypatch):
        pytest.importorskip('aiohttp')
        pin_claude_binary(monkeypatch, tmp_path)
        runner = RecordingRunner(canned_claude_result())

        result = await invoke_claude_agent(
            prompt='hello',
            system_prompt='sys',
            cwd=tmp_path,
            env_overrides={'ANTHROPIC_BASE_URL': 'http://127.0.0.1:1'},
            runner=runner,
        )

        [spawn] = runner.calls
        assert spawn.env['ANTHROPIC_BASE_URL'].startswith('http://127.0.0.1:')
        assert spawn.env['ANTHROPIC_BASE_URL'] != 'http://127.0.0.1:1'
        assert result.bridge_settings == BridgeSettings(stream_forced_off=True, output_cap=8192)

    async def test_no_endpoint_records_no_bridge(self, tmp_path, monkeypatch):
        pin_claude_binary(monkeypatch, tmp_path)
        runner = RecordingRunner(canned_claude_result())

        result = await invoke_claude_agent(
            prompt='hello', system_prompt='sys', cwd=tmp_path, env_overrides=None, runner=runner,
        )

        assert result.bridge_settings is None

    async def test_a_malformed_marker_is_refused_before_spawning(self, tmp_path, monkeypatch):
        pin_claude_binary(monkeypatch, tmp_path)
        runner = RecordingRunner(canned_claude_result())

        with pytest.raises(ValueError, match='DF_VLLM_BRIDGE'):
            await invoke_claude_agent(
                prompt='hello',
                system_prompt='sys',
                cwd=tmp_path,
                env_overrides={'ANTHROPIC_BASE_URL': 'https://x', VLLM_BRIDGE_ENV: 'yes'},
                runner=runner,
            )

        assert runner.calls == []


# ── caller-level timed_out propagation (characterization tests) ───────────────


@pytest.mark.asyncio
class TestClaudeCallerPropagatesTimedOut:
    """invoke_claude_agent must propagate timed_out=True from subprocess result."""

    async def test_claude_caller_propagates_timed_out(self, tmp_path):
        """invoke_claude_agent returns AgentResult with timed_out=True when subprocess timed out."""
        timed_result = SubprocessResult(stdout='', stderr='timeout', returncode=1,
                                         duration_ms=100, timed_out=True)
        agent = await invoke_claude_agent(
            prompt='hello', system_prompt='sys', cwd=tmp_path,
            model='claude-sonnet-4-5', timeout_seconds=30.0,
            runner=AsyncMock(return_value=timed_result),
        )
        assert agent.timed_out is True


class TestInvokeClaudeAgentForwardsStartupGraceSecs:
    """invoke_claude_agent must forward startup_grace_secs down to run_cli_subprocess."""

    async def test_invoke_claude_agent_forwards_startup_grace_secs(self, tmp_path):
        """startup_grace_secs passed to invoke_claude_agent reaches run_cli_subprocess.

        Fails today: invoke_claude_agent has no startup_grace_secs param → TypeError.
        After step-10 it is forwarded via _invoke_claude to run_cli_subprocess.
        """
        captured: dict = {}
        minimal_result = SubprocessResult(
            stdout='', stderr='', returncode=0, duration_ms=0,
        )

        async def capturing_run_subprocess(cmd, cwd, env, **kwargs):
            captured.update(kwargs)
            return minimal_result

        await invoke_claude_agent(
            prompt='x', system_prompt='s', cwd=tmp_path,
            startup_grace_secs=33.0,
            runner=capturing_run_subprocess,
        )

        assert captured['transcript'].startup_grace_secs == 33.0, (
            f'startup_grace_secs not forwarded to run_cli_subprocess; captured={captured!r}'
        )


class TestInvokeClaudeAgentForwardsServerErrorStartupGrace:
    """invoke_claude_agent hands server_error_startup_grace_secs to the runner's TranscriptWatch (C5)."""

    @staticmethod
    async def _captured_watch(tmp_path, **kwargs) -> TranscriptWatch:
        captured: dict = {}

        async def capturing_run_subprocess(cmd, cwd, env, **runner_kwargs):
            captured.update(runner_kwargs)
            return SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=0)

        await invoke_claude_agent(
            prompt='x', system_prompt='s', cwd=tmp_path,
            runner=capturing_run_subprocess, **kwargs,
        )
        return captured['transcript']

    async def test_a_set_extension_reaches_the_transcript_watch(self, tmp_path):
        watch = await self._captured_watch(tmp_path, server_error_startup_grace_secs=444.0)

        assert watch.server_error_startup_grace_secs == 444.0

    async def test_an_omitted_extension_leaves_it_unset(self, tmp_path):
        watch = await self._captured_watch(tmp_path)

        assert watch.server_error_startup_grace_secs is None


class TestInvokeClaudeAgentForwardsProgressExtensionParams:
    """invoke_claude_agent must forward working_idle_secs/absolute_cap_secs to run_cli_subprocess.

    Task 2360 step-3 RED: fails until invoke_claude_agent (and _invoke_claude)
    grow these params and thread them through to run_cli_subprocess (step-4 GREEN).
    """

    async def test_invoke_claude_agent_forwards_working_idle_secs_and_absolute_cap_secs(self, tmp_path):
        """working_idle_secs/absolute_cap_secs passed to invoke_claude_agent reach run_cli_subprocess.

        Fails today: invoke_claude_agent has no such params → TypeError.
        """
        captured: dict = {}
        minimal_result = SubprocessResult(
            stdout='', stderr='', returncode=0, duration_ms=0,
        )

        async def capturing_run_subprocess(cmd, cwd, env, **kwargs):
            captured.update(kwargs)
            return minimal_result

        await invoke_claude_agent(
            prompt='x', system_prompt='s', cwd=tmp_path,
            working_idle_secs=1800.0,
            absolute_cap_secs=7200.0,
            runner=capturing_run_subprocess,
        )

        assert captured['transcript'].working_idle_secs == 1800.0, (
            f'working_idle_secs not forwarded to run_cli_subprocess; captured={captured!r}'
        )
        assert captured['transcript'].absolute_cap_secs == 7200.0, (
            f'absolute_cap_secs not forwarded to run_cli_subprocess; captured={captured!r}'
        )


# ── StructuredOutput schema tool must never be blocked (CLI 2.1.168) ───────
#
# CLI 2.1.168 delivers --json-schema structured output through a synthetic tool
# named ``StructuredOutput``.  A ``disallowed_tools=['*']`` wildcard (used by the
# pure-classifier curator/recon callers) would also deny that tool, so every
# structured answer would be permission-denied → error_max_structured_output_retries.
# When an ``output_schema`` is set, the ``'*'`` is replaced by ``--tools ''``,
# the registry filter that leaves only StructuredOutput.


def _capture_cmd_exec(captured_cmd):
    """Fake ``create_subprocess_exec`` that records argv and returns a success."""

    async def fake_exec(*args, **kwargs):
        captured_cmd.extend(args)
        proc = MagicMock()
        proc.communicate = AsyncMock(return_value=(
            _successful_json_output().encode(),
            b'',
        ))
        proc.returncode = 0
        proc.terminate = MagicMock()
        proc.kill = MagicMock()
        proc.wait = AsyncMock()
        return proc

    return fake_exec


def _disallowed_segment(cmd):
    """Return the value list rendered after ``--disallowed-tools`` (up to the
    next ``--flag``)."""
    assert '--disallowed-tools' in cmd, f'no --disallowed-tools in {cmd}'
    idx = cmd.index('--disallowed-tools')
    seg = []
    for arg in cmd[idx + 1:]:
        if isinstance(arg, str) and arg.startswith('--'):
            break
        seg.append(arg)
    return seg


@pytest.mark.asyncio
class TestSchemaToolNotDisallowed:
    """With an output schema, the ``'*'`` deny wildcard becomes ``--tools ''``;
    without one, it is preserved verbatim.
    """

    _SCHEMA = {
        'type': 'object',
        'properties': {'answer': {'type': 'string'}},
        'required': ['answer'],
        'additionalProperties': False,
    }

    async def test_wildcard_with_schema_emits_empty_tools_registry(self, tmp_path):
        captured_cmd = []
        with patch('shared.claude_runner.asyncio.create_subprocess_exec',
                   side_effect=_capture_cmd_exec(captured_cmd)):
            await invoke_claude_agent(
                prompt='hi', system_prompt='sys', cwd=tmp_path,
                disallowed_tools=['*'], output_schema=self._SCHEMA,
            )
        assert captured_cmd[captured_cmd.index('--tools') + 1] == ''
        assert '--disallowed-tools' not in captured_cmd
        assert '*' not in captured_cmd
        assert 'StructuredOutput' not in captured_cmd
        assert '--json-schema' in captured_cmd

    async def test_available_tools_is_forwarded_as_the_registry_filter(self, tmp_path):
        captured_cmd = []
        with patch('shared.claude_runner.asyncio.create_subprocess_exec',
                   side_effect=_capture_cmd_exec(captured_cmd)):
            await invoke_claude_agent(
                prompt='hi', system_prompt='sys', cwd=tmp_path,
                available_tools=['Read', 'Grep', 'Glob'], output_schema=self._SCHEMA,
            )
        assert captured_cmd[captured_cmd.index('--tools') + 1] == 'Read,Grep,Glob'
        assert '--json-schema' in captured_cmd

    async def test_setting_sources_is_forwarded(self, tmp_path):
        captured_cmd = []
        with patch('shared.claude_runner.asyncio.create_subprocess_exec',
                   side_effect=_capture_cmd_exec(captured_cmd)):
            await invoke_claude_agent(
                prompt='hi', system_prompt='sys', cwd=tmp_path,
                available_tools=['Read'], output_schema=self._SCHEMA, setting_sources=[],
            )
        assert captured_cmd[captured_cmd.index('--setting-sources') + 1] == ''

    async def test_wildcard_without_schema_is_preserved(self, tmp_path):
        """judge.py case: ['*'] with no output_schema must keep blocking all tools."""
        captured_cmd = []
        with patch('shared.claude_runner.asyncio.create_subprocess_exec',
                   side_effect=_capture_cmd_exec(captured_cmd)):
            await invoke_claude_agent(
                prompt='hi', system_prompt='sys', cwd=tmp_path,
                disallowed_tools=['*'], output_schema=None,
            )
        seg = _disallowed_segment(captured_cmd)
        assert seg == ['*']
        assert '--json-schema' not in captured_cmd

    async def test_specific_list_with_schema_passes_through(self, tmp_path):
        """A specific deny-list (no '*') is rendered unchanged even with a schema."""
        captured_cmd = []
        with patch('shared.claude_runner.asyncio.create_subprocess_exec',
                   side_effect=_capture_cmd_exec(captured_cmd)):
            await invoke_claude_agent(
                prompt='hi', system_prompt='sys', cwd=tmp_path,
                disallowed_tools=['Bash', 'Read'], output_schema=self._SCHEMA,
            )
        seg = _disallowed_segment(captured_cmd)
        assert seg == ['Bash', 'Read']


# ── _cpu_priority_prefix helper ───────────────────────────────────────────────


class TestCpuPriorityPrefix:
    """Unit tests for _cpu_priority_prefix(env) helper in claude_runner."""

    def test_returns_nice_prefix_for_valid_nice_10(self):
        """env with DF_AGENT_CPU_NICE='10' returns ['nice', '-n', '10']."""
        env = {'DF_AGENT_CPU_NICE': '10'}
        assert _cpu_priority_prefix(env) == ['nice', '-n', '10']

    def test_returns_nice_prefix_for_nice_1(self):
        """DF_AGENT_CPU_NICE='1' (minimum valid) returns ['nice', '-n', '1']."""
        env = {'DF_AGENT_CPU_NICE': '1'}
        assert _cpu_priority_prefix(env) == ['nice', '-n', '1']

    def test_returns_nice_prefix_for_nice_19(self):
        """DF_AGENT_CPU_NICE='19' (maximum valid) returns ['nice', '-n', '19']."""
        env = {'DF_AGENT_CPU_NICE': '19'}
        assert _cpu_priority_prefix(env) == ['nice', '-n', '19']

    def test_returns_empty_for_absent_key(self):
        """Empty dict (key absent) → []."""
        assert _cpu_priority_prefix({}) == []

    def test_returns_empty_for_empty_string(self):
        """DF_AGENT_CPU_NICE='' (empty string) → []."""
        env = {'DF_AGENT_CPU_NICE': ''}
        assert _cpu_priority_prefix(env) == []

    def test_returns_empty_for_zero(self):
        """DF_AGENT_CPU_NICE='0' (not de-prioritizing) → []."""
        env = {'DF_AGENT_CPU_NICE': '0'}
        assert _cpu_priority_prefix(env) == []

    def test_returns_empty_for_negative(self):
        """DF_AGENT_CPU_NICE='-3' (needs privilege) → []."""
        env = {'DF_AGENT_CPU_NICE': '-3'}
        assert _cpu_priority_prefix(env) == []

    def test_returns_empty_for_garbage(self):
        """DF_AGENT_CPU_NICE='garbage' (malformed) → []."""
        env = {'DF_AGENT_CPU_NICE': 'garbage'}
        assert _cpu_priority_prefix(env) == []

    def test_pops_df_agent_cpu_nice_from_env(self):
        """_cpu_priority_prefix pops DF_AGENT_CPU_NICE from the env dict."""
        env = {'DF_AGENT_CPU_NICE': '10', 'OTHER': 'val'}
        _cpu_priority_prefix(env)
        assert 'DF_AGENT_CPU_NICE' not in env
        assert env.get('OTHER') == 'val'  # other keys untouched

    def test_pops_key_even_when_returning_empty(self):
        """DF_AGENT_CPU_NICE='0' is popped (returns []) — key is still removed."""
        env = {'DF_AGENT_CPU_NICE': '0'}
        _cpu_priority_prefix(env)
        assert 'DF_AGENT_CPU_NICE' not in env

    def test_nice_binary_absent_returns_empty(self):
        """Returns [] when nice is not on PATH — degrades to no-renice, never fails spawn."""
        env = {'DF_AGENT_CPU_NICE': '10'}
        with patch('shared.claude_runner.shutil.which', return_value=None):
            result = _cpu_priority_prefix(env)
        assert result == []
        # Key is still popped so a nested invocation won't try again.
        assert 'DF_AGENT_CPU_NICE' not in env


@pytest.mark.asyncio
class TestRunSubprocessCpuPriorityPrefix:
    """Integration: run_cli_subprocess prepends nice prefix when DF_AGENT_CPU_NICE is set."""

    async def test_nice_prefix_prepended_to_argv(self, tmp_path):
        """run_cli_subprocess spawns ['nice', '-n', '10', 'claude', '--x'] when DF_AGENT_CPU_NICE='10'."""
        captured_args = []
        captured_kwargs: dict = {}

        async def fake_exec(*args, **kwargs):
            captured_args.extend(args)
            captured_kwargs.update(kwargs)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(b'', b''))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await run_cli_subprocess(
                ['claude', '--x'], tmp_path, env={'DF_AGENT_CPU_NICE': '10'},
                backend='claude', model='test',
                transcript=TranscriptWatch(),
            )

        assert captured_args[:3] == ['nice', '-n', '10'], f'Expected nice prefix; got {captured_args[:3]}'
        assert captured_args[3:5] == ['claude', '--x']
        # DF_AGENT_CPU_NICE must be stripped from the env so it does not leak
        # to the child and cannot double-renice nested invocations.
        assert 'DF_AGENT_CPU_NICE' not in captured_kwargs.get('env', {}), (
            'DF_AGENT_CPU_NICE leaked into the subprocess env'
        )

    async def test_no_prefix_without_df_agent_cpu_nice(self, tmp_path):
        """run_cli_subprocess spawns ['claude', '--x'] exactly when env has no DF_AGENT_CPU_NICE."""
        captured_args = []

        async def fake_exec(*args, **kwargs):
            captured_args.extend(args)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(b'', b''))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await run_cli_subprocess(
                ['claude', '--x'], tmp_path, env={},
                backend='claude', model='test',
                transcript=TranscriptWatch(),
            )

        assert captured_args == ['claude', '--x'], f'Expected bare argv; got {captured_args}'


@pytest.mark.asyncio
class TestRunSubprocessCpuGovernPrefix:
    """Integration: run_cli_subprocess prepends govern prefix when DF_AGENT_CPU_GOVERN is set."""

    async def test_govern_prefix_prepended_to_argv(self, tmp_path):
        """run_cli_subprocess spawns [<exec>, '--role', 'task', '--', 'claude', '--x'] with govern env."""
        exec_file = tmp_path / 'cpu-governed-exec.sh'
        exec_file.write_text('#!/bin/sh\nexec "$@"\n')
        exec_file.chmod(0o755)

        captured_args = []
        captured_kwargs: dict = {}

        async def fake_exec(*args, **kwargs):
            captured_args.extend(args)
            captured_kwargs.update(kwargs)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(b'', b''))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await run_cli_subprocess(
                ['claude', '--x'], tmp_path, env={'DF_AGENT_CPU_GOVERN': str(exec_file)},
                backend='claude', model='test',
                transcript=TranscriptWatch(),
            )

        assert captured_args[:4] == [str(exec_file), '--role', 'task', '--'], (
            f'Expected govern prefix; got {captured_args[:4]}'
        )
        assert captured_args[4:6] == ['claude', '--x']
        assert 'DF_AGENT_CPU_GOVERN' not in captured_kwargs.get('env', {}), (
            'DF_AGENT_CPU_GOVERN leaked into the subprocess env'
        )

    async def test_govern_outermost_nice_inner(self, tmp_path):
        """With both govern + nice, argv is [<exec>, '--role', 'task', '--', 'nice', '-n', '10', 'claude', '--x']."""
        exec_file = tmp_path / 'cpu-governed-exec.sh'
        exec_file.write_text('#!/bin/sh\nexec "$@"\n')
        exec_file.chmod(0o755)

        captured_args = []
        captured_kwargs: dict = {}

        async def fake_exec(*args, **kwargs):
            captured_args.extend(args)
            captured_kwargs.update(kwargs)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(b'', b''))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await run_cli_subprocess(
                ['claude', '--x'], tmp_path, env={'DF_AGENT_CPU_GOVERN': str(exec_file), 'DF_AGENT_CPU_NICE': '10'},
                backend='claude', model='test',
                transcript=TranscriptWatch(),
            )

        expected_prefix = [str(exec_file), '--role', 'task', '--', 'nice', '-n', '10']
        assert captured_args[:7] == expected_prefix, (
            f'Expected govern-outermost nice-inner prefix; got {captured_args[:7]}'
        )
        assert captured_args[7:9] == ['claude', '--x']
        # Both DF_* keys stripped from child env
        child_env = captured_kwargs.get('env', {})
        assert 'DF_AGENT_CPU_GOVERN' not in child_env
        assert 'DF_AGENT_CPU_NICE' not in child_env

    async def test_no_prefix_without_govern_or_nice(self, tmp_path):
        """run_cli_subprocess spawns ['claude', '--x'] exactly when no DF_* keys set (regression guard)."""
        captured_args = []

        async def fake_exec(*args, **kwargs):
            captured_args.extend(args)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(b'', b''))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await run_cli_subprocess(
                ['claude', '--x'], tmp_path, env={},
                backend='claude', model='test',
                transcript=TranscriptWatch(),
            )

        assert captured_args == ['claude', '--x'], f'Expected bare argv; got {captured_args}'


class TestCpuGovernPrefix:
    """Unit tests for _cpu_govern_prefix(env) helper in claude_runner."""

    def test_returns_empty_for_absent_key(self):
        """Empty dict (key absent) → []."""
        from shared.claude_runner import _cpu_govern_prefix
        assert _cpu_govern_prefix({}) == []

    def test_returns_empty_for_empty_string(self, tmp_path):
        """DF_AGENT_CPU_GOVERN='' (empty string) → []."""
        from shared.claude_runner import _cpu_govern_prefix
        env = {'DF_AGENT_CPU_GOVERN': ''}
        assert _cpu_govern_prefix(env) == []

    def test_returns_govern_prefix_for_executable(self, tmp_path):
        """DF_AGENT_CPU_GOVERN set to an executable → [<path>, '--role', 'task', '--']."""
        from shared.claude_runner import _cpu_govern_prefix
        exec_file = tmp_path / 'cpu-governed-exec.sh'
        exec_file.write_text('#!/bin/sh\nexec "$@"\n')
        exec_file.chmod(0o755)
        env = {'DF_AGENT_CPU_GOVERN': str(exec_file)}
        result = _cpu_govern_prefix(env)
        assert result == [str(exec_file), '--role', 'task', '--']

    def test_returns_empty_for_non_executable_path(self, tmp_path):
        """DF_AGENT_CPU_GOVERN set to a non-executable path → [] (fail-open)."""
        from shared.claude_runner import _cpu_govern_prefix
        f = tmp_path / 'not-exec.sh'
        f.write_text('#!/bin/sh\n')
        f.chmod(0o644)
        env = {'DF_AGENT_CPU_GOVERN': str(f)}
        assert _cpu_govern_prefix(env) == []

    def test_returns_empty_for_missing_path(self, tmp_path):
        """DF_AGENT_CPU_GOVERN set to a nonexistent path → [] (fail-open)."""
        from shared.claude_runner import _cpu_govern_prefix
        env = {'DF_AGENT_CPU_GOVERN': str(tmp_path / 'nonexistent.sh')}
        assert _cpu_govern_prefix(env) == []

    def test_pops_df_agent_cpu_govern_from_env(self, tmp_path):
        """_cpu_govern_prefix pops DF_AGENT_CPU_GOVERN from the env dict."""
        from shared.claude_runner import _cpu_govern_prefix
        exec_file = tmp_path / 'cpu-governed-exec.sh'
        exec_file.write_text('#!/bin/sh\n')
        exec_file.chmod(0o755)
        env = {'DF_AGENT_CPU_GOVERN': str(exec_file), 'OTHER': 'val'}
        _cpu_govern_prefix(env)
        assert 'DF_AGENT_CPU_GOVERN' not in env
        assert env.get('OTHER') == 'val'

    def test_pops_key_even_when_returning_empty(self, tmp_path):
        """DF_AGENT_CPU_GOVERN pointing at non-executable is popped (returns []) — key removed."""
        from shared.claude_runner import _cpu_govern_prefix
        env = {'DF_AGENT_CPU_GOVERN': '/tmp/nonexistent-govern.sh'}
        _cpu_govern_prefix(env)
        assert 'DF_AGENT_CPU_GOVERN' not in env


# ── stdin-starvation race (task 3147 / esc-3118-1) ───────────────────────────
#
# The confirmed root cause of the pre-turn `CLI_INPUT_REJECTED` burst: the
# spawn path handed the child a bare PIPE and left the prompt bytes to be
# written by the EVENT LOOP after `execve`.  The claude CLI gives up on an
# empty stdin after ~3s and exits on argument validation, so any event-loop
# stall >= that deadline in the window between exec and the parent's write
# silently loses the run (turns=0, cost=0, timed_out=False).
#
# These tests reproduce that gap deterministically rather than probabilistically
# (see the module's design note in claude_runner._materialize_stdin): the failure
# is not "load" per se, it is ">=3s of wall clock between child exec and the
# parent's stdin write", so the tests inject exactly that gap.

# The stubs and the loop-starving exec fake live in shared.testing_stdin —
# ONE definition, importable from either package's suite.  Their stderr is
# coupled to CLI_INPUT_REQUIRED_MARKERS by an import-time check in that module.


@pytest.mark.asyncio
class TestStdinStarvationRace:
    """The prompt reaches the child even when the parent's loop stalls after spawn."""

    @pytest.mark.timeout(30)
    async def test_prompt_delivered_when_event_loop_starved_after_spawn(self, tmp_path):
        """A 1.0s post-spawn loop stall must not cost the child its prompt.

        RED before task 3147: the payload was written by the loop via
        ``communicate(input=...)``, so the stalled parent missed the stub's
        deadline and the child exited on argument validation with empty stdout.
        """
        stub = tmp_path / 'stub_cli.py'
        stub.write_text(STDIN_STARVATION_STUB)

        payload = b'X' * 4242

        with patch(
            'shared.claude_runner.asyncio.create_subprocess_exec',
            side_effect=make_starving_exec(1.0),
        ):
            result = await run_cli_subprocess(
                [sys.executable, str(stub)], tmp_path, env={},
                backend='claude', model='stub', timeout_seconds=20.0, stdin_data=payload,
                transcript=TranscriptWatch(),
            )

        assert result.returncode == 0, (
            f'stub CLI rejected the invocation; stderr={result.stderr!r}'
        )
        # The child received the WHOLE payload, not a truncated prefix.
        assert result.stdout.strip() == f'GOT:{len(payload)}'
        # Neither production marker line may appear.
        assert 'no stdin data received' not in result.stderr
        assert 'Input must be provided' not in result.stderr

    @pytest.mark.timeout(60)
    async def test_concurrent_starved_spawns_each_receive_their_own_payload(self, tmp_path):
        """8 concurrent spawns under ONE starved loop each get their own payload.

        This is the "under load" coverage: genuine concurrency, used to prove
        payload ISOLATION rather than to trigger the timing race (which the
        injected loop block already makes deterministic).

        RED against two plausible-but-wrong implementations:
          * a pre-filled ``os.pipe()`` fix — every payload here exceeds the
            65536-byte default pipe capacity, so ``os.write`` would block the
            parent before spawn with no reader attached and deadlock until this
            test's timeout;
          * any shared or module-level scratch buffer — the payloads have
            distinct lengths AND distinct content, and each result is matched
            back to its own invocation by digest.
        """
        stub = tmp_path / 'digest_cli.py'
        stub.write_text(STDIN_DIGEST_STUB)

        # Distinct length AND distinct fill byte; every one >65536.
        payloads = [bytes([65 + i]) * (70_000 + i * 1_000) for i in range(8)]

        with patch(
            'shared.claude_runner.asyncio.create_subprocess_exec',
            side_effect=make_starving_exec(0.5),
        ):
            results = await asyncio.gather(*[
                run_cli_subprocess(
                    [sys.executable, str(stub)], tmp_path, env={},
                    backend='claude', model=f'stub-{i}', timeout_seconds=40.0, stdin_data=payload,
                    transcript=TranscriptWatch(),
                )
                for i, payload in enumerate(payloads)
            ])

        for i, (payload, result) in enumerate(zip(payloads, results, strict=True)):
            expected = f'GOT:{len(payload)}:{hashlib.sha256(payload).hexdigest()[:16]}'
            assert result.returncode == 0, (
                f'spawn {i} rejected the invocation; stderr={result.stderr!r}'
            )
            assert result.stdout.strip() == expected, (
                f'spawn {i} received the wrong payload — expected {expected}, '
                f'got {result.stdout.strip()!r} (cross-wired or truncated)'
            )

    @pytest.mark.timeout(30)
    async def test_stdin_survives_govern_and_nice_wrapper_chain(self, tmp_path):
        """The pre-materialized payload survives the govern → nice → CLI exec chain.

        The cpu-govern wrapper was named as a suspect for the original race and
        was REFUTED as its cause (it is inert in the live deployment:
        ``cpu_governance.exec_path`` is unset, so ``_cpu_govern_prefix`` emits
        nothing).  But it remains a live risk to the FIX: ``cpu-governed-exec.sh``
        execs ``systemd-run --user --scope``, and an exec chain that re-opened or
        redirected fd 0 would silently destroy the pre-materialized payload.

        The DF_AGENT_* pop assertions are kept alongside so the govern/nice env
        contract stays pinned next to the stdin one.
        """
        stub = tmp_path / 'stub_cli.py'
        stub.write_text(STDIN_STARVATION_STUB)

        govern = tmp_path / 'cpu-governed-exec.sh'
        govern.write_text('#!/bin/sh\n# consume the `--role <role> --` contract, then exec in place\nshift 3\nexec "$@"\n')
        govern.chmod(0o755)

        payload = b'Z' * 4242
        captured_args: list = []
        captured_kwargs: dict = {}
        starving = make_starving_exec(1.0)

        async def capturing_starving_exec(*args, **kwargs):
            captured_args.extend(args)
            captured_kwargs.update(kwargs)
            return await starving(*args, **kwargs)

        env = {
            'DF_AGENT_CPU_GOVERN': str(govern),
            'DF_AGENT_CPU_NICE': '10',
            # `nice` is resolved by /bin/sh from the child's PATH.
            'PATH': os.environ.get('PATH', ''),
        }

        with patch(
            'shared.claude_runner.asyncio.create_subprocess_exec',
            side_effect=capturing_starving_exec,
        ):
            result = await run_cli_subprocess(
                [sys.executable, str(stub)], tmp_path, env=env,
                backend='claude', model='stub', timeout_seconds=20.0, stdin_data=payload,
                transcript=TranscriptWatch(),
            )

        # The wrapper chain really was in play (govern outermost, nice inner).
        assert captured_args[:7] == [
            str(govern), '--role', 'task', '--', 'nice', '-n', '10',
        ], f'expected govern-outermost nice-inner prefix; got {captured_args[:7]}'

        assert result.returncode == 0, (
            f'stub CLI rejected the invocation through the wrapper chain; '
            f'stderr={result.stderr!r}'
        )
        assert result.stdout.strip() == f'GOT:{len(payload)}'
        assert 'no stdin data received' not in result.stderr

        # Both DF_* keys stripped from the child env.
        child_env = captured_kwargs.get('env', {})
        assert 'DF_AGENT_CPU_GOVERN' not in child_env
        assert 'DF_AGENT_CPU_NICE' not in child_env

    async def test_none_stdin_data_still_inherits_stdin(self, tmp_path):
        """stdin_data=None must still spawn with stdin=None (inherited).

        Pins the contract run_cli_subprocess's own docstring states — "``None``
        leaves stdin inherited from the parent".  Without it, a
        refactor that unconditionally materialized (handing the child an EMPTY
        temp file) would hand every stdin_data=None caller instant EOF on fd 0
        instead of the parent's own stdin, and nothing here would notice:
        test_proc_tree_populated_on_real_timeout spawns a real `sleep 30`,
        which neither reads stdin nor cares what it is.
        """
        captured_kwargs: dict = {}

        async def fake_exec(*args, **kwargs):
            captured_kwargs.update(kwargs)
            proc = MagicMock()
            proc.communicate = AsyncMock(return_value=(b'', b''))
            proc.returncode = 0
            proc.terminate = MagicMock()
            proc.kill = MagicMock()
            proc.wait = AsyncMock()
            return proc

        with patch('shared.claude_runner.asyncio.create_subprocess_exec', side_effect=fake_exec):
            await run_cli_subprocess(
                ['true'], tmp_path, env={},
                backend='claude', model='stub', timeout_seconds=20.0, stdin_data=None,
                transcript=TranscriptWatch(),
            )

        assert 'stdin' in captured_kwargs
        assert captured_kwargs['stdin'] is None, (
            f'stdin_data=None must inherit stdin; got {captured_kwargs["stdin"]!r}'
        )


class TestMaterializeStdin:
    """The helper's two deliberate, load-bearing promises (task 3147).

    Both are asserted in ``_materialize_stdin``'s docstring and neither was
    otherwise executed by any test, so a refactor could have quietly dropped
    either one with the whole suite still green.
    """

    def test_write_failure_propagates_and_closes_the_file(self):
        """An OSError mid-write escapes, with the fd already closed.

        "Raises rather than falling back to ``stdin=PIPE``" is grounded in the
        ``no-silent-fail-soft`` design invariant: an ``except OSError: return
        None`` fallback would reinstate the bare PIPE — and therefore the exact
        task-3147 race — in precisely the degraded conditions (disk pressure,
        exhausted fds) where the event loop is most likely to be stalled.

        The fd-leak half is asserted on the REAL file object's ``.closed``
        rather than by counting ``/proc/self/fd`` entries: it is the same fact,
        stated directly, and immune to an unrelated fd opened by pytest between
        the two counts.
        """
  # SIM115: the whole point is a handle that outlives the `with` —
        # it must still be inspectable (`.closed`) after the call under test.
        real = tempfile.TemporaryFile()  # noqa: SIM115
        try:
            proxy = MagicMock(wraps=real)
            proxy.write.side_effect = OSError(28, 'No space left on device')

            with (
                patch('shared.claude_runner.tempfile.TemporaryFile', return_value=proxy),
                pytest.raises(OSError),
            ):
                _materialize_stdin(b'payload')

            proxy.close.assert_called_once()
            assert real.closed, (
                '_materialize_stdin leaked the fd on the write-failure path'
            )
        finally:
            if not real.closed:
                real.close()

    def test_tempfile_creation_failure_propagates(self):
        """Fd exhaustion at creation raises too — no fallback arm anywhere."""
        with (
            patch(
                'shared.claude_runner.tempfile.TemporaryFile',
                side_effect=OSError(24, 'Too many open files'),
            ),
            pytest.raises(OSError),
        ):
            _materialize_stdin(b'payload')

    def test_child_receives_a_read_only_unlinked_fd(self):
        """The fd handed to the child is O_RDONLY, unlinked, and at offset 0.

        ``tempfile.TemporaryFile()`` opens ``O_RDWR``, and fd 0 is inherited by
        the child's whole subtree (bwrap, the systemd-run scope, nice, the CLI,
        and every tool the agent spawns).  The pipe this replaced gave the child
        a read-only end, so the narrowing keeps that capability unchanged.
        """
        f = _materialize_stdin(b'payload')
        try:
            accmode = fcntl.fcntl(f.fileno(), fcntl.F_GETFL) & os.O_ACCMODE
            assert accmode == os.O_RDONLY, (
                f'child stdin is writable (accmode={accmode}); the agent subtree '
                f'can write to its own prompt'
            )
            # Still O_TMPFILE-unlinked: no name in the filesystem namespace.
            assert os.readlink(f'/proc/self/fd/{f.fileno()}').endswith('(deleted)')
            assert f.tell() == 0
            assert f.read() == b'payload'
        finally:
            f.close()

    def test_read_only_narrowing_is_best_effort(self, caplog):
        """A failed narrowing degrades to the read-write fd, loudly.

        The narrowing is defense-in-depth; the race-closing invariant (payload
        resident in the kernel before execve) holds either way.  So a host
        where ``/proc`` is unavailable must still spawn — it must NOT lose every
        agent — and it must say so rather than degrade silently.
        """
        with (
            caplog.at_level(logging.WARNING),
            patch('shared.claude_runner.open', side_effect=OSError(2, 'No such file')),
        ):
            f = _materialize_stdin(b'payload')
        try:
            assert f.tell() == 0, 'fallback handle is not rewound'
            assert f.read() == b'payload', 'fallback handle lost the payload'
        finally:
            f.close()

        assert any(
            'read-only fd' in r.message for r in caplog.records
        ), f'narrowing was skipped silently; records={[r.message for r in caplog.records]}'
