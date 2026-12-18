"""The canned probe stdouts in ``_usage_gate_seam`` yield the verdicts their docstrings claim.

The UsageGate suites choose a fake CLI's answer by the verdict it should
produce, so each claim is pinned here against
``shared.account_probe.probe_verdict``: a canned stdout that drifts fails
here, not inside a suite that relies on it. The fake CLI exits 0 after every
answer, so 0 is the exit code judged.

The attempt and lease builders (``failed_attempt``, ``held_lease``,
``foreign_lease``) are pinned the same way, on a real gate: each must reach the
gate path its docstring names, or a suite built on it tests something else.
"""

from __future__ import annotations

import logging
import os
from datetime import timedelta
from unittest.mock import patch

import pytest
from _usage_gate_seam import (
    BUDGET_ABORT,
    NOT_SERVED,
    SERVED,
    RecordingCostStore,
    account,
    auth_rejected,
    cap_result,
    failed_attempt,
    foreign_lease,
    held_lease,
    reset_ahead,
    token_for,
)
from _usage_gate_test_helpers import cap_banner, observed_reset

from shared.account_probe import ProbeFinding, probe_verdict
from shared.account_state import AccountPhase
from shared.cli_result import parse_claude_cli_output
from shared.config_models import AccountConfig, UsageCapConfig
from shared.invocation_outcome import CapHit, classify_invocation
from shared.testing import drive_to
from shared.usage_gate import AccountVerdict, InvokeSlot, UsageGate

#: The exit code of ``shared.testing_fake_claude``'s fake after each answer.
_FAKE_CLI_EXIT = 0


@pytest.mark.parametrize(
    ('stdout', 'finding'),
    [
        pytest.param(SERVED, ProbeFinding.SERVED, id='SERVED'),
        pytest.param(BUDGET_ABORT, ProbeFinding.SERVED, id='BUDGET_ABORT'),
        pytest.param(NOT_SERVED, ProbeFinding.NOT_SERVED, id='NOT_SERVED'),
        pytest.param(
            cap_result("You've hit your usage limit · resets in 2h"), ProbeFinding.CAPPED,
            id='cap_result-cap',
        ),
        pytest.param(
            cap_result("You're close to your usage limit"), ProbeFinding.CAPPED,
            id='cap_result-near-cap',
        ),
        pytest.param(auth_rejected(), ProbeFinding.AUTH_REJECTED, id='auth_rejected-401'),
        pytest.param(auth_rejected(403), ProbeFinding.AUTH_REJECTED, id='auth_rejected-403'),
    ],
)
def test_each_canned_stdout_yields_the_verdict_it_claims(
    stdout: str, finding: ProbeFinding,
) -> None:
    result = parse_claude_cli_output(stdout=stdout, stderr='', returncode=_FAKE_CLI_EXIT)

    assert probe_verdict(_FAKE_CLI_EXIT, result).finding is finding


# ── attempts and leases ──────────────────────────────────────────────────────


def make_gate(
    account_names: list[str], *, cost_store: RecordingCostStore | None = None,
) -> UsageGate:
    """A real gate over *account_names*, each holding :func:`token_for` its name."""
    env_vars = {f'TEST_TOKEN_{name.upper()}': token_for(name) for name in account_names}
    config = UsageCapConfig(accounts=[
        AccountConfig(name=name, oauth_token_env=f'TEST_TOKEN_{name.upper()}')
        for name in account_names
    ])
    with patch.dict(os.environ, env_vars):
        return UsageGate(config, cost_store=cost_store)


class TestFailedAttempt:
    def test_is_a_zero_cost_failure(self) -> None:
        attempt = failed_attempt('anything')

        assert attempt.success is False
        assert attempt.cost_usd == 0.0

    def test_carrying_a_cap_banner_classifies_as_a_cap(self) -> None:
        attempt = failed_attempt("You've hit your usage limit · resets in 2h")

        assert isinstance(classify_invocation(attempt, strict_confirm=True), CapHit)


class TestHeldLease:
    def test_leases_the_named_account_with_its_token(self) -> None:
        gate = make_gate(['a', 'b'])

        held = held_lease(gate, 'b')

        assert (held.name, held.token) == ('b', token_for('b'))

    def test_a_late_cap_on_it_goes_through_the_stale_lease_to_the_capped_account(self) -> None:
        gate = make_gate(['a', 'b'])
        held = held_lease(gate, 'b')
        first_reset = reset_ahead(timedelta(hours=5))
        drive_to(gate, 'b', AccountPhase.CAPPED, resets_at=first_reset)
        assert gate.lease_is_current(held) is False

        decision = InvokeSlot(gate, held).observe(
            failed_attempt(cap_banner(timedelta(hours=2))),
        )

        assert decision.verdict is AccountVerdict.CAPPED
        new_reset = observed_reset(decision)
        assert new_reset != first_reset
        snap = account(gate, 'b')
        assert (snap.phase, snap.resets_at) == (AccountPhase.CAPPED, new_reset)

    def test_refuses_an_account_the_gate_will_not_lease_alone(self) -> None:
        gate = make_gate(['a', 'b'])
        drive_to(gate, 'b', AccountPhase.CAPPED)

        with pytest.raises(ValueError, match="'b'"):
            held_lease(gate, 'b')


class TestForeignLease:
    def test_a_cap_on_it_is_unattributed_and_changes_no_account(self) -> None:
        gate = make_gate(['a', 'b'])
        before = gate.account_snapshot()

        decision = InvokeSlot(gate, foreign_lease()).observe(
            failed_attempt(cap_banner(timedelta(hours=2))),
        )

        assert decision.verdict is AccountVerdict.UNATTRIBUTED_CAP
        assert gate.account_snapshot() == before

    async def test_it_is_also_stale_so_an_observe_takes_the_q4_path(
        self, caplog: pytest.LogCaptureFixture,
    ) -> None:
        store = RecordingCostStore()
        gate = make_gate(['a', 'b'], cost_store=store)
        lease = foreign_lease()
        assert gate.lease_is_current(lease) is False

        with caplog.at_level(logging.WARNING, logger='shared.usage_gate'):
            InvokeSlot(gate, lease).observe(failed_attempt(cap_banner(timedelta(hours=2))))
        await gate.flush_events()

        assert [row.account_name for row in store.of_type('lease_stale')] == ['gone']
        assert [
            record.levelno for record in caplog.records if 'stale lease' in record.getMessage()
        ] == [logging.WARNING]
        await gate.shutdown()
