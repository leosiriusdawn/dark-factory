"""invoke_agent refuses a sub-floor budget on both claude paths before any spawn (S20 δ, B13).

The sandboxed path builds its own argv through ``build_claude_argv`` and never
reaches ``shared.cli_invoke._invoke_claude``, so the floor must hold there on
its own: a future re-fork of that argv build that drops the check fails here.
Both paths raise the same error, so each case also asserts which path it took:
the sandboxed path consults ``resolve_active_backend`` exactly once, and the
unsandboxed path never consults it.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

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
def _bwrap_identity_sandbox() -> Iterator[MagicMock]:
    """Offer the sandboxed branch through public sandbox_dispatch names only.

    Yields the ``resolve_active_backend`` mock, whose call count shows whether
    invoke_agent took the sandboxed branch: it is consulted only there, and
    answering ``'bwrap'`` keeps invoke_agent on that branch.
    """
    with (
        patch(
            'orchestrator.agents.sandbox_dispatch.resolve_active_backend',
            return_value='bwrap',
        ) as resolve_backend,
        patch(
            'orchestrator.agents.sandbox_dispatch.wrap_command',
            side_effect=lambda cmd, *args, **kwargs: cmd,
        ),
    ):
        yield resolve_backend


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('sandbox_modules', 'backend_consultations'),
    [
        pytest.param(None, 0, id='unsandboxed'),
        pytest.param(['shared'], 1, id='sandboxed'),
    ],
)
async def test_a_sub_floor_budget_is_refused_before_any_spawn(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    sandbox_modules: list[str] | None,
    backend_consultations: int,
) -> None:
    for var in ('DF_AGENT_CPU_NICE', 'DF_AGENT_CPU_GOVERN'):
        monkeypatch.delenv(var, raising=False)
    runner = _RecordingRunner()

    with _bwrap_identity_sandbox() as resolve_backend, pytest.raises(
        InvocationBudgetBelowFloor,
    ) as excinfo:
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

    assert resolve_backend.call_count == backend_consultations
    assert excinfo.value.floor_usd == INVOCATION_COST_FLOOR_USD
    assert str(INVOCATION_COST_FLOOR_USD) in str(excinfo.value)
    assert runner.calls == []
