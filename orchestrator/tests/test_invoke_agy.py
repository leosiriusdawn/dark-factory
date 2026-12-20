"""invoke_agent(backend='gemini') driving the Antigravity CLI (agy) through an injected runner.

No agy runs: a recording runner answers each spawn with the stream-json or
`agy usage` shape measured in plans/antigravity-harness-probe-2026-12.md and
snapshots the run home the child would see.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
from _agy_signin_fixture import (
    SIGNIN_MARKER_RELPATH,
    SIGNIN_TOKEN,
    SIGNIN_TOKEN_RELPATH,
    provision_agy_signin,
)
from _operator_home_fixture import OPERATOR_ENV_VARS, write_operator_home
from _plan_tools_mcp_fixture import plan_tools_mcp
from shared.cli_result import SubprocessResult
from shared.process_cost import ProcessCostBasis
from shared.sandbox import landlock
from shared.testing_sandbox import fake_sandbox_probes

from orchestrator.agents import sandbox_dispatch
from orchestrator.agents.agy_backend import (
    AgySigninMissing,
    agy_argv,
    agy_stdin,
    agy_usage_argv,
)
from orchestrator.agents.invoke import invoke_agent

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

MODEL = 'gemini-4-neon'
PROMPT = 'do step-1\nwith "quotes"'
TIMEOUT_SECS = 600.0
FRESH, CACHED, OUTPUT = 86_486, 849_584, 13_838
PRICES = {MODEL: {'input_per_1m': 3.0, 'cached_input_per_1m': 0.15, 'output_per_1m': 15.0}}
RESET = '2026-12-18T21:41:08Z'


def _stream(*, status: str = 'SUCCESS', error: str | None = None) -> str:
    result: dict[str, Any] = {
        'conversation_id': 'conv-1', 'status': status, 'response': 'done', 'num_turns': 1,
        'usage': {'input_tokens': FRESH, 'output_tokens': OUTPUT, 'thinking_tokens': 900,
                  'cache_read_tokens': CACHED, 'total_tokens': FRESH + OUTPUT},
    }
    if error is not None:
        result['error'] = error
    events = [
        {'event': 'init', 'conversation_id': 'conv-1', 'init': {'model': MODEL}},
        {'event': 'step_update', 'step_update': {
            'step_index': 1, 'state': 'DONE', 'step_type': 'agent_response',
        }},
        {'event': 'result', 'result': result},
    ]
    return '\n'.join(json.dumps(event) for event in events) + '\n'


def _usage(*, gemini_5h: float) -> str:
    return json.dumps({'command': {'data': {'groups': [{'name': 'Gemini Models', 'buckets': [
        {'id': 'gemini-weekly', 'window': 'weekly', 'remaining_fraction': 0.6, 'reset_time': RESET},
        {'id': 'gemini-5h', 'window': '5h', 'remaining_fraction': gemini_5h, 'reset_time': RESET},
    ]}]}}})


def _answer(stdout: str, returncode: int = 0, *, timed_out: bool = False) -> SubprocessResult:
    return SubprocessResult(
        stdout=stdout, stderr='', returncode=returncode, duration_ms=200_000, timed_out=timed_out,
    )


@dataclass
class Spawn:
    cmd: list[str]
    cwd: Path
    env: dict[str, str]
    kw: dict[str, Any]
    home: Path
    files: dict[str, str]


@dataclass
class AgyRunner:
    """A CliRunner answering the run and the usage read, recording what each child would see."""

    run: SubprocessResult = field(default_factory=lambda: _answer(_stream()))
    usage: SubprocessResult = field(default_factory=lambda: _answer(_usage(gemini_5h=0.5)))
    spawns: list[Spawn] = field(default_factory=list)

    async def __call__(
        self, cmd: list[str], cwd: Path, env: dict[str, str], **kw: Any,
    ) -> SubprocessResult:
        home = Path(env['HOME'])
        files = {
            str(path.relative_to(home)): path.read_text()
            for path in home.rglob('*') if path.is_file()
        }
        self.spawns.append(Spawn(list(cmd), cwd, dict(env), kw, home, files))
        return self.usage if 'usage' in cmd else self.run


@pytest.fixture
def operator_home(tmp_path, monkeypatch) -> Path:
    op = write_operator_home(tmp_path / 'operator')
    monkeypatch.setenv('HOME', str(op))
    for name in OPERATOR_ENV_VARS:
        monkeypatch.delenv(name, raising=False)
    return op


@pytest.fixture
def signin(tmp_path, monkeypatch, operator_home) -> Path:
    return provision_agy_signin(monkeypatch, tmp_path / 'antigravity')


@pytest.fixture
def worktree(tmp_path) -> Path:
    wt = tmp_path / 'wt'
    wt.mkdir()
    (wt / 'README.md').write_text('fixture\n')
    return wt


async def _invoke(worktree: Path, runner: AgyRunner, **overrides: Any):
    kwargs: dict[str, Any] = {
        'prompt': PROMPT,
        'system_prompt': 'ROLE SYSTEM PROMPT',
        'cwd': worktree,
        'model': MODEL,
        'backend': 'gemini',
        'effort': 'high',
        'mcp_config': plan_tools_mcp(),
        'timeout_seconds': TIMEOUT_SECS,
        'prices': PRICES,
        'runner': runner,
    }
    kwargs.update(overrides)
    return await invoke_agent(**kwargs)


@pytest.mark.usefixtures('signin')
class TestTheRunSpawn:

    async def test_the_run_is_one_stream_json_turn_fed_on_stdin(self, worktree):
        runner = AgyRunner()
        await _invoke(worktree, runner)
        [run] = runner.spawns
        assert run.cmd == agy_argv(MODEL, 'high', TIMEOUT_SECS)
        assert run.cwd == worktree
        assert run.kw['stdin_data'] == agy_stdin(PROMPT).encode()
        assert run.kw['backend'] == 'gemini'
        assert run.kw['model'] == MODEL
        assert run.kw['transcript'] is None

    async def test_the_watchdog_fires_a_minute_after_agys_own_print_timeout(self, worktree):
        runner = AgyRunner()
        await _invoke(worktree, runner)
        [run] = runner.spawns
        assert run.kw['timeout_seconds'] == TIMEOUT_SECS + 60

    async def test_under_landlock_the_run_home_is_writable(self, worktree, monkeypatch):
        fake_sandbox_probes(monkeypatch, landlock_ok=True, bwrap_ok=False)
        saved = sandbox_dispatch.get_backend()
        sandbox_dispatch.set_backend('landlock')
        try:
            runner = AgyRunner()
            await _invoke(worktree, runner, sandbox_modules=['shared'], sandbox_extras=['/x'])
        finally:
            sandbox_dispatch.set_backend(saved)
        [run] = runner.spawns
        assert run.cmd == landlock.build_landlock_command(
            agy_argv(MODEL, 'high', TIMEOUT_SECS), worktree, ['shared'],
            writable_extras=['/x', str(run.home)],
        )


@pytest.mark.usefixtures('signin')
class TestTheRunHome:

    async def test_the_child_home_carries_the_signin_servers_and_system_prompt(self, worktree):
        runner = AgyRunner()
        await _invoke(worktree, runner)
        [run] = runner.spawns
        assert run.files[str(SIGNIN_TOKEN_RELPATH)] == SIGNIN_TOKEN
        assert run.files[str(SIGNIN_MARKER_RELPATH)] == ''
        assert json.loads(run.files['.gemini/config/mcp_config.json']) == {'mcpServers': {
            'plan-tools': {'command': '/venv/bin/python', 'args': ['-m', 'plan_tools'], 'env': {}},
        }}
        assert run.files['.gemini/GEMINI.md'] == 'ROLE SYSTEM PROMPT'

    async def test_the_operators_session_bus_and_the_google_api_keys_never_reach_the_child(
        self, worktree, monkeypatch,
    ):
        operator_bus = 'unix:path=/run/user/1000/bus'
        monkeypatch.setenv('DBUS_SESSION_BUS_ADDRESS', operator_bus)
        monkeypatch.setenv('GEMINI_API_KEY', 'gem-secret')
        monkeypatch.setenv('GOOGLE_API_KEY', 'goog-secret')
        runner = AgyRunner()
        await _invoke(worktree, runner)
        [run] = runner.spawns
        address = run.env['DBUS_SESSION_BUS_ADDRESS']
        assert address.startswith('unix:path=')
        assert not Path(address.removeprefix('unix:path=')).exists()
        assert address != operator_bus
        for name in ('GEMINI_API_KEY', 'GOOGLE_API_KEY'):
            assert name not in run.env
        assert run.env['HOME'] == str(run.home)

    async def test_the_run_home_is_gone_after_the_call(self, worktree):
        runner = AgyRunner()
        await _invoke(worktree, runner)
        [run] = runner.spawns
        assert not run.home.exists()


@pytest.mark.usefixtures('signin')
class TestTheResult:

    async def test_a_successful_stream_is_priced_with_its_cached_share(self, worktree):
        result = await _invoke(worktree, AgyRunner())
        assert result.success is True
        assert result.output == 'done'
        assert result.input_tokens == FRESH
        assert result.cache_read_tokens == CACHED
        assert result.output_tokens == OUTPUT
        assert result.cost_basis is ProcessCostBasis.USAGE_ESTIMATE
        assert result.cost_usd == pytest.approx(FRESH * 3e-6 + CACHED * 0.15e-6 + OUTPUT * 15e-6)

    async def test_a_success_reads_no_quota(self, worktree):
        runner = AgyRunner()
        await _invoke(worktree, runner)
        assert len(runner.spawns) == 1

    async def test_a_failed_run_reads_the_quota_in_the_same_home(self, worktree):
        runner = AgyRunner(run=_answer(_stream(status='ERROR', error='model error'), 3))
        result = await _invoke(worktree, runner)
        run, usage = runner.spawns
        assert usage.cmd == agy_usage_argv()
        assert usage.home == run.home
        assert usage.kw['timeout_seconds'] == 60
        assert usage.kw['backend'] == 'gemini'
        assert result.success is False
        assert result.api_error_status is None

    async def test_an_exhausted_5h_bucket_makes_the_failure_a_429(self, worktree):
        runner = AgyRunner(
            run=_answer(_stream(status='ERROR', error='model error'), 3),
            usage=_answer(_usage(gemini_5h=0)),
        )
        result = await _invoke(worktree, runner)
        assert result.api_error_status == 429
        assert 'RESOURCE_EXHAUSTED' in result.output
        assert 'gemini-5h' in result.output

    async def test_an_unusable_quota_read_leaves_the_failure_unmarked(self, worktree):
        runner = AgyRunner(
            run=_answer(_stream(status='ERROR', error='model error'), 3),
            usage=_answer('Error: not signed in', 1),
        )
        result = await _invoke(worktree, runner)
        assert len(runner.spawns) == 2
        assert result.api_error_status is None

    async def test_a_watchdog_kill_reads_no_quota(self, worktree):
        runner = AgyRunner(run=_answer('', 1, timed_out=True))
        result = await _invoke(worktree, runner)
        assert len(runner.spawns) == 1
        assert result.timed_out is True


class TestRefusedBeforeAnySpawn:

    @pytest.mark.usefixtures('signin')
    async def test_no_wall_clock_is_refused(self, worktree):
        runner = AgyRunner()
        with pytest.raises(ValueError, match='wall.clock'):
            await _invoke(worktree, runner, timeout_seconds=None)
        assert runner.spawns == []

    @pytest.mark.usefixtures('operator_home')
    async def test_a_missing_signin_is_refused(self, worktree, tmp_path, monkeypatch):
        empty = tmp_path / 'no-signin'
        empty.mkdir()
        monkeypatch.setenv('ORCH_ANTIGRAVITY_HOME', str(empty))
        runner = AgyRunner()
        with pytest.raises(AgySigninMissing):
            await _invoke(worktree, runner)
        assert runner.spawns == []

    @pytest.mark.usefixtures('signin')
    async def test_a_worktree_carrying_a_workspace_mcp_config_is_refused(self, worktree):
        (worktree / '.agents').mkdir()
        (worktree / '.agents' / 'mcp_config.json').write_text('{"mcpServers": {}}')
        runner = AgyRunner()
        with pytest.raises(ValueError, match='mcp_config.json'):
            await _invoke(worktree, runner)
        assert runner.spawns == []
