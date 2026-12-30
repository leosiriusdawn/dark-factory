"""invoke_with_cap_retry reports every dispatched attempt to an ApiHealthReporter.

Contract: plans/server-side-api-error-handling-prd.md C4/C1 ("Phase 3 adds:
report to ApiHealthGate"), task 3327.  The executor classifies each dispatched
attempt once into a ``Decision``; its ``outcome`` is what the provider-health
breaker is fed.  C4's rate denominator is COMPLETED invocations, so every
attempt reports, not only the one whose result is returned.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

import pytest

from shared.api_health import ApiHealthReporter
from shared.cli_invoke import invoke_with_cap_retry
from shared.cli_result import AgentResult, is_cli_invocation_rejected
from shared.invocation_outcome import OK, InvocationOutcome, ServerError

_LABEL = 'Task 7 [implementer]'


@dataclass(frozen=True)
class _Report:
    outcome: InvocationOutcome
    task_id: str | None
    account: str
    role: str


@dataclass
class _RecordingReporter:
    """An ApiHealthReporter double that records each report in arrival order."""

    reports: list[_Report] = field(default_factory=list)

    async def report(
        self,
        outcome: InvocationOutcome,
        *,
        task_id: str | None,
        account: str,
        role: str,
    ) -> object:
        self.reports.append(_Report(outcome=outcome, task_id=task_id, account=account, role=role))
        return None


class _RaisingReporter:
    async def report(
        self,
        outcome: InvocationOutcome,
        *,
        task_id: str | None,
        account: str,
        role: str,
    ) -> object:
        raise RuntimeError('gate bug')


class _ScriptedInvoke:
    """A fake dispatched-attempt invoke_fn returning scripted results in order."""

    def __init__(self, *results: AgentResult) -> None:
        self._results = list(results)
        self.calls = 0

    async def __call__(self, **_kwargs: Any) -> AgentResult:
        self.calls += 1
        return self._results.pop(0)


def _ok() -> AgentResult:
    return AgentResult(success=True, output='done', cost_usd=0.5, turns=3, duration_ms=9_000)


def _http_529() -> AgentResult:
    """A fast, non-timed-out provider overload: the CLI exits with a 529 body."""
    return AgentResult(
        success=False,
        output='API Error: 529 Overloaded',
        cost_usd=0.0,
        turns=1,
        duration_ms=4_000,
        api_error_status=529,
    )


def _cli_rejected() -> AgentResult:
    result = AgentResult(
        success=False,
        output='',
        subtype='error_cli_input_rejected',
        stderr=(
            'Error: Input must be provided either through stdin or as a prompt '
            'argument when using --print\n'
        ),
        turns=0,
        cost_usd=0.0,
        duration_ms=2_100,
    )
    assert is_cli_invocation_rejected(result)
    return result


async def _invoke(
    invoke: _ScriptedInvoke,
    *,
    api_health: ApiHealthReporter | None,
    task_id: str = '7',
    role: str = 'implementer',
) -> AgentResult:
    kwargs: dict[str, Any] = {} if api_health is None else {'api_health': api_health}
    return await invoke_with_cap_retry(
        None,
        _LABEL,
        task_id=task_id,
        role=role,
        invoke_fn=invoke,
        prompt='do the work',
        **kwargs,
    )


class TestEveryAttemptReports:
    async def test_a_529_reports_one_server_error_labelled_with_task_and_role(self) -> None:
        reporter = _RecordingReporter()
        result = await _invoke(_ScriptedInvoke(_http_529()), api_health=reporter)

        assert result.api_error_status == 529
        assert reporter.reports == [
            _Report(outcome=ServerError(status=529), task_id='7', account='', role='implementer')
        ]

    async def test_a_success_reports_ok(self) -> None:
        reporter = _RecordingReporter()
        await _invoke(_ScriptedInvoke(_ok()), api_health=reporter, role='reviewer')

        assert len(reporter.reports) == 1
        assert isinstance(reporter.reports[0].outcome, OK)
        assert reporter.reports[0].role == 'reviewer'

    async def test_a_retried_attempt_reports_too_in_dispatch_order(self) -> None:
        """The free pre-turn-rejection retry dispatches twice; both are completions."""
        reporter = _RecordingReporter()
        invoke = _ScriptedInvoke(_cli_rejected(), _ok())
        result = await _invoke(invoke, api_health=reporter)

        assert invoke.calls == 2
        assert result.success is True
        assert len(reporter.reports) == 2
        assert not isinstance(reporter.reports[0].outcome, OK)
        assert isinstance(reporter.reports[1].outcome, OK)

    async def test_a_task_less_caller_reports_task_id_none(self) -> None:
        """'' must not become a synthetic task that attests failure breadth."""
        reporter = _RecordingReporter()
        await _invoke(_ScriptedInvoke(_http_529()), api_health=reporter, task_id='', role='watcher')

        assert reporter.reports[0].task_id is None
        assert reporter.reports[0].role == 'watcher'


class TestReporterIsolation:
    async def test_a_raising_reporter_never_fails_the_invocation(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.WARNING, logger='shared.cli_invoke')
        result = await _invoke(_ScriptedInvoke(_ok()), api_health=_RaisingReporter())

        assert result.success is True
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert any(
            _LABEL in r.getMessage() and 'gate bug' in r.getMessage() for r in warnings
        ), [r.getMessage() for r in warnings]

    async def test_no_reporter_means_no_report_and_unchanged_behaviour(self) -> None:
        invoke = _ScriptedInvoke(_http_529())
        result = await _invoke(invoke, api_health=None)

        assert invoke.calls == 1
        assert result.api_error_status == 529
        assert result.success is False
