"""B13: the invocation cost floor (S20 δ, PRD C6 and D14).

``build_claude_argv`` refuses a ``max_budget_usd`` below
``INVOCATION_COST_FLOOR_USD`` before it builds anything, so a misconfigured
role fails loudly at the caller instead of as a silent ``error_max_budget_usd``
from the CLI.  The usage-gate probe builds its own argv and keeps its own
sub-floor budget.
"""

from __future__ import annotations

import json
import sys
import tempfile
from pathlib import Path
from typing import Any

import pytest

from shared.claude_argv import (
    INVOCATION_COST_FLOOR_USD,
    InvocationBudgetBelowFloor,
    build_claude_argv,
    require_budget_at_floor,
    resolve_claude_binary,
)
from shared.cli_invoke import invoke_claude_agent
from shared.config_models import AccountConfig, UsageCapConfig
from shared.usage_gate import UsageGate

# Case (f) spawns one recording fake of the CLI.
pytestmark = pytest.mark.medium


@pytest.fixture
def pinned_claude(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> str:
    """Pin CLAUDE_BINARY at a real executable that does nothing."""
    exec_file = tmp_path / 'claude'
    exec_file.write_text('#!/bin/sh\nexit 0\n')
    exec_file.chmod(0o755)
    monkeypatch.setenv('CLAUDE_BINARY', str(exec_file))
    return str(exec_file)


def _build(max_budget_usd: float, **overrides: Any) -> tuple[list[str], list[str]]:
    kwargs: dict[str, Any] = {
        'model': 'sonnet',
        'max_budget_usd': max_budget_usd,
        'system_prompt': 's',
        'max_turns': 1,
        'permission_mode': 'bypassPermissions',
        'allowed_tools': None,
        'disallowed_tools': None,
        'mcp_config': None,
        'output_schema': None,
        'effort': None,
        'resume_session_id': None,
        'session_id': None,
    }
    kwargs.update(overrides)
    return build_claude_argv(**kwargs)


def _unlink(temp_files: list[str]) -> None:
    for path in temp_files:
        Path(path).unlink(missing_ok=True)


def test_a_sub_floor_budget_is_refused_naming_floor_budget_and_model(pinned_claude: str) -> None:
    with pytest.raises(InvocationBudgetBelowFloor) as excinfo:
        _build(0.10)

    exc = excinfo.value
    assert isinstance(exc, ValueError)
    assert exc.floor_usd == INVOCATION_COST_FLOOR_USD == 0.25
    assert exc.budget_usd == 0.10
    assert exc.model == 'sonnet'
    message = str(exc)
    assert '0.25' in message
    assert '0.1' in message
    assert 'sonnet' in message


def test_a_check_for_no_single_model_names_none() -> None:
    # The floor is model-independent; a caller checking a budget that funds no
    # single model (a CLI option, a multi-model probe, a remaining lifetime
    # budget) passes no model, and the refusal does not invent one.
    with pytest.raises(InvocationBudgetBelowFloor) as excinfo:
        require_budget_at_floor(0.10)

    exc = excinfo.value
    assert exc.model is None
    assert exc.budget_usd == 0.10
    message = str(exc)
    assert 'model' not in message
    assert str(INVOCATION_COST_FLOOR_USD) in message


def test_a_refused_budget_creates_no_temp_file(
    pinned_claude: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    spawn_tmp = tmp_path / 'spawn-tmp'
    spawn_tmp.mkdir()
    monkeypatch.setattr(tempfile, 'tempdir', str(spawn_tmp))
    mcp_config = {'mcpServers': {}}

    with pytest.raises(InvocationBudgetBelowFloor):
        _build(0.10, mcp_config=mcp_config)
    assert list(spawn_tmp.iterdir()) == []

    # Control: the redirect is live, so an accepted build lands its files here.
    _, temp_files = _build(INVOCATION_COST_FLOOR_USD, mcp_config=mcp_config)
    try:
        assert sorted(Path(p).parent for p in temp_files) == [spawn_tmp, spawn_tmp]
    finally:
        _unlink(temp_files)


def test_a_budget_at_the_floor_builds(pinned_claude: str) -> None:
    cmd, temp_files = _build(INVOCATION_COST_FLOOR_USD)
    try:
        at = cmd.index('--max-budget-usd')
        assert cmd[at + 1] == str(INVOCATION_COST_FLOOR_USD)
    finally:
        _unlink(temp_files)


def test_a_nan_budget_is_refused(pinned_claude: str) -> None:
    with pytest.raises(InvocationBudgetBelowFloor):
        _build(float('nan'))


class _RecordingRunner:
    """A CliRunner that records each call; the refusal must leave it unused."""

    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    async def __call__(self, cmd: list[str], cwd: Path, env: dict[str, str], **kwargs: Any) -> Any:
        self.calls.append(list(cmd))
        raise AssertionError('the cost floor must refuse before any spawn')


@pytest.mark.asyncio
async def test_the_non_sandbox_invocation_refuses_before_spawning(
    pinned_claude: str, tmp_path: Path,
) -> None:
    runner = _RecordingRunner()

    with pytest.raises(InvocationBudgetBelowFloor):
        await invoke_claude_agent(
            prompt='hi',
            system_prompt='s',
            cwd=tmp_path,
            model='sonnet',
            max_turns=1,
            max_budget_usd=0.10,
            runner=runner,
        )

    assert runner.calls == []


def _recording_fake_claude(tmp_path: Path) -> tuple[Path, Path]:
    """An executable that appends its argv as one JSON line and prints a served result."""
    fake = tmp_path / 'fake-claude'
    record = tmp_path / 'fake-claude-argv.jsonl'
    served = json.dumps({
        'type': 'result',
        'subtype': 'success',
        'is_error': False,
        'result': 'ok',
        'num_turns': 1,
        'total_cost_usd': 0.002,
    })
    fake.write_text(
        f'#!{sys.executable}\n'
        'import json, sys\n'
        f'with open({str(record)!r}, "a") as fh:\n'
        '    fh.write(json.dumps(sys.argv) + "\\n")\n'
        f'sys.stdout.write({served!r})\n'
    )
    fake.chmod(0o755)
    return fake, record


@pytest.mark.asyncio
async def test_the_usage_gate_probe_keeps_its_own_sub_floor_budget(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
) -> None:
    fake, record = _recording_fake_claude(tmp_path)
    monkeypatch.setenv('CLAUDE_BINARY', str(fake))
    assert resolve_claude_binary() == str(fake), 'the fake must be the CLI that runs'
    # Built here rather than through _usage_gate_test_helpers.make_gate, which
    # replaces the probe with a mock: this case needs the real probe to spawn
    # the fake.  _run_probe is the probe's only entry point until ε lands a
    # public account_probe.run_probe; drive that seam here once it exists.
    monkeypatch.setenv('TEST_TOKEN_A', 'fake-token-a')
    gate = UsageGate(UsageCapConfig(
        accounts=[AccountConfig(name='a', oauth_token_env='TEST_TOKEN_A')],
        wait_for_reset=False,
    ))

    assert await gate._run_probe(gate._accounts[0]) is True

    argv = json.loads(record.read_text().splitlines()[0])
    at = argv.index('--max-budget-usd')
    assert argv[at + 1] == '0.01'
