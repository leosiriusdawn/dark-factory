"""invoke_agent refuses a sub-floor budget on both claude paths before any spawn (S20 δ, B13).

The sandboxed path builds its own argv through ``build_claude_argv`` and never
reaches ``shared.cli_invoke._invoke_claude``, so the floor must hold there on
its own: a future re-fork of that argv build that drops the check fails here.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, nullcontext
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from shared.claude_argv import INVOCATION_COST_FLOOR_USD, InvocationBudgetBelowFloor

from orchestrator.agents.invoke import invoke_agent


class _RecordingRunner:
    """A CliRunner that records each call; the refusal must leave it unused."""

    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    async def __call__(self, cmd: list[str], cwd: Path, env: dict[str, str], **kwargs: Any) -> Any:
        self.calls.append(list(cmd))
        raise AssertionError('the cost floor must refuse before any spawn')


@contextmanager
def _bwrap_identity_sandbox() -> Iterator[None]:
    """Reach the sandboxed branch through public sandbox_dispatch names only."""
    with (
        patch('orchestrator.agents.sandbox_dispatch.resolve_active_backend', return_value='bwrap'),
        patch(
            'orchestrator.agents.sandbox_dispatch.wrap_command',
            side_effect=lambda cmd, *args, **kwargs: cmd,
        ),
    ):
        yield


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('sandbox_modules', 'dispatch_context'),
    [
        pytest.param(None, nullcontext, id='unsandboxed'),
        pytest.param(['shared'], _bwrap_identity_sandbox, id='sandboxed'),
    ],
)
async def test_a_sub_floor_budget_is_refused_before_any_spawn(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    sandbox_modules: list[str] | None,
    dispatch_context: Callable[[], AbstractContextManager[None]],
) -> None:
    for var in ('DF_AGENT_CPU_NICE', 'DF_AGENT_CPU_GOVERN'):
        monkeypatch.delenv(var, raising=False)
    runner = _RecordingRunner()

    with dispatch_context(), pytest.raises(InvocationBudgetBelowFloor) as excinfo:
        await invoke_agent(
            prompt='hi',
            system_prompt='s',
            cwd=tmp_path,
            model='opus',
            max_turns=1,
            max_budget_usd=0.10,
            sandbox_modules=sandbox_modules,
            runner=runner,
        )

    assert excinfo.value.floor_usd == INVOCATION_COST_FLOOR_USD
    assert str(INVOCATION_COST_FLOOR_USD) in str(excinfo.value)
    assert runner.calls == []
