"""The public seam of ``shared.account_probe`` (S20 ε, PRD B11 and D10).

The probe's verdict is a pure function of the finished CLI run, and
``run_probe`` spawns the real CLI (here a fake one named by ``CLAUDE_BINARY``)
without ever touching the gate.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from shared.account_probe import (
    PROBE_BUDGET_USD,
    ProbeFinding,
    ProbeVerdict,
    probe_argv,
    probe_verdict,
    run_probe,
)
from shared.account_state import ProbeSpawnError
from shared.cli_result import parse_claude_cli_output
from shared.invocation_outcome import CapHit, classify_invocation
from shared.testing_fake_claude import install_fake_claude_cli

pytestmark = pytest.mark.medium

_CAP_BANNER = "You're out of extra usage · resets in 2h"


def _result_line(**fields: object) -> str:
    return json.dumps({'type': 'result', 'num_turns': 1, 'total_cost_usd': 0.002, **fields})


_SERVED = _result_line(subtype='success', is_error=False, result='ok')
_BUDGET_ABORT = _result_line(subtype='error_max_budget_usd', is_error=True, result='')
_FORBIDDEN = _result_line(
    subtype='success', is_error=True, api_error_status=403,
    result='Your organization has disabled Claude subscription access',
)
_FORBIDDEN_WITH_CAP_TEXT = _result_line(
    subtype='success', is_error=True, api_error_status=403,
    result="You've hit your usage limit · resets in 2h",
)


class TestProbeVerdict:
    def test_cap_text_is_capped_with_the_classifiers_reset(self) -> None:
        result = parse_claude_cli_output(stdout='', stderr=_CAP_BANNER, returncode=1)

        verdict = probe_verdict(1, result)

        assert verdict.finding is ProbeFinding.CAPPED
        assert verdict.served is False
        assert 'out of extra usage' in verdict.reason
        outcome = classify_invocation(result, strict_confirm=False)
        assert isinstance(outcome, CapHit) and outcome.resets_at is not None
        assert verdict.resets_at is not None
        assert abs(verdict.resets_at - outcome.resets_at) < timedelta(seconds=5)
        ahead = verdict.resets_at - datetime.now(UTC)
        assert timedelta(minutes=110) < ahead <= timedelta(hours=2)

    @pytest.mark.parametrize(('returncode', 'stdout'), [(1, _BUDGET_ABORT), (0, _SERVED)])
    def test_a_budget_abort_or_a_success_is_served(self, returncode: int, stdout: str) -> None:
        result = parse_claude_cli_output(stdout=stdout, stderr='', returncode=returncode)

        verdict = probe_verdict(returncode, result)

        assert verdict.finding is ProbeFinding.SERVED
        assert verdict.served is True
        assert verdict.resets_at is None

    @pytest.mark.parametrize('stdout', [_FORBIDDEN, _FORBIDDEN_WITH_CAP_TEXT])
    def test_a_403_is_auth_rejected_even_beside_cap_text(self, stdout: str) -> None:
        result = parse_claude_cli_output(stdout=stdout, stderr='', returncode=1)

        verdict = probe_verdict(1, result)

        assert verdict.finding is ProbeFinding.AUTH_REJECTED
        assert verdict.served is False
        assert verdict.resets_at is None
        assert '403' in verdict.reason

    def test_an_empty_run_is_not_served(self) -> None:
        result = parse_claude_cli_output(stdout='', stderr='', returncode=1)

        verdict = probe_verdict(1, result)

        assert verdict.finding is ProbeFinding.NOT_SERVED
        assert verdict.served is False
        assert verdict.resets_at is None
        assert 'exit 1' in verdict.reason

    @pytest.mark.parametrize(
        'finding', [ProbeFinding.SERVED, ProbeFinding.AUTH_REJECTED, ProbeFinding.NOT_SERVED],
    )
    def test_only_a_capped_verdict_carries_a_reset(self, finding: ProbeFinding) -> None:
        when = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)

        with pytest.raises(ValueError, match=finding.value) as raised:
            ProbeVerdict(finding, 'r', resets_at=when)

        assert when.isoformat() in str(raised.value)

    def test_a_capped_verdict_may_carry_a_reset(self) -> None:
        when = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)

        assert ProbeVerdict(ProbeFinding.CAPPED, 'r', resets_at=when).resets_at == when


class TestRunProbe:
    @pytest.mark.asyncio
    async def test_a_served_fake_cli_is_served_with_the_probe_argv(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    ) -> None:
        fake = install_fake_claude_cli(tmp_path / 'fake', [_SERVED])
        monkeypatch.setenv('CLAUDE_BINARY', str(fake.executable))
        monkeypatch.delenv('DF_AGENT_CPU_GOVERN', raising=False)
        config_dir = tmp_path / 'config'
        config_dir.mkdir()

        verdict = await run_probe(token='fake-token-a', config_dir=config_dir)

        assert verdict.finding is ProbeFinding.SERVED
        assert probe_argv()[0] == str(fake.executable)
        [argv] = fake.recorded_argv()
        assert str(PROBE_BUDGET_USD) == '0.01'
        assert argv[argv.index('--max-budget-usd') + 1] == '0.01'
        assert argv[argv.index('--model') + 1] == 'haiku'
        assert argv[argv.index('--max-turns') + 1] == '1'

    @pytest.mark.asyncio
    async def test_a_missing_binary_raises_probe_spawn_error(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path,
    ) -> None:
        missing = tmp_path / 'no-such-claude'
        monkeypatch.setenv('CLAUDE_BINARY', str(missing))

        with pytest.raises(ProbeSpawnError) as raised:
            await run_probe(token=None, config_dir=tmp_path)

        assert raised.value.binary == str(missing)
