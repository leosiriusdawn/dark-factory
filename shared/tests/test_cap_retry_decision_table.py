"""B8: the consumer side of C7 — the pure decision table ``decide``.

S20 η (task 9846).  ``invoke_with_cap_retry`` is an executor over
``decide(decision, attempt, policy) -> Step``: the slot's one ``Decision``
for the attempt, the facts the executor measured about it, and the caller's
retry policy.  The first matching row wins:

- M: a run ended on a required MCP connect failure -> Return;
- 0: AuthFailed on a call that spends no pool account -> Return;
- 1: verdict AUTH_FAILED -> RetryFresh(AUTH_FAILOVER);
- 2: ModelNotFound -> Return;
- 3: a pre-turn CLI rejection with retries left -> RetryFresh(CLI_REJECTION);
- 4: a zero-output wedge on an armed resume -> RetryFresh(WEDGED_RESUME);
- 5: a CapHit no pool account can fail over (verdict not CAPPED: ungated,
  an account-less slot, or an unattributed cap) -> Wait its own window, then
  RESUME_IF_ELIGIBLE on a pool backend or FRESH otherwise (Leo's rule
  2026-12-20: an invocation never ends on a cap);
- 6: verdict CAPPED -> Wait(RESUME_IF_ELIGIBLE);
- 7: ServerError -> Return;
- 8: an armed resume that timed out with progress -> Return;
- 9: an armed resume the CLI rejected -> RetryFresh(RESUME_REJECTED);
- 10: anything else -> Return, its reason naming the kind of ending: a CLI
  rejection with its retry spent, a failed armed resume, or FINISHED.

Every Return carries the ReturnReason of the row that returned it, so the
executor's log note never re-derives the row.

Rows 5 and 6 give up (GiveUp) once the caller's patience is spent: the
count bound first, then the wall-clock bound.
"""

from __future__ import annotations

import dataclasses
from datetime import UTC, datetime, timedelta

import pytest

from shared.cap_markers import REAL_CLI_CAP_HIT_MESSAGES, REAL_CLI_NEAR_CAP_MESSAGES
from shared.cli_invoke import (
    AttemptFacts,
    FreshReason,
    GiveUp,
    RetryFresh,
    RetryPolicy,
    Return,
    ReturnReason,
    Then,
    Wait,
    decide,
)
from shared.cli_result import AgentResult
from shared.invocation_outcome import CapHit, classify_invocation
from shared.mcp_connect_status import FailedMcpServer
from shared.usage_gate import AccountVerdict, Decision

NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
CLI_REJECTED_STDERR = (
    'Error: Input must be provided either through stdin or as a prompt argument '
    'when using --print'
)
RESUME_REJECTED_STDERR = 'No conversation found with session ID: 4aed993b'


# ── builders ────────────────────────────────────────────────────────────────


def _result(**kw) -> AgentResult:
    kw.setdefault('success', False)
    kw.setdefault('output', '')
    return AgentResult(**kw)


def _decision(
    result: AgentResult,
    verdict: AccountVerdict = AccountVerdict.NOT_ACCOUNT,
    *,
    backend: str = 'claude',
) -> Decision:
    outcome = classify_invocation(result, strict_confirm=True, backend=backend)
    return Decision(outcome, verdict, 'a' if verdict is not AccountVerdict.NOT_ACCOUNT else '', None)


def _facts(result: AgentResult, **kw) -> AttemptFacts:
    base = {
        'result': result,
        'backend': 'claude',
        'leases_account': True,
        'armed': False,
        'cli_rejections_used': 0,
        'cap_hits': 0,
        'elapsed_secs': 1.0,
        'observed_at': NOW,
    }
    base.update(kw)
    return AttemptFacts(**base)


def _policy(**kw) -> RetryPolicy:
    base = {
        'resume_on_cap_hit': True,
        'cap_wait_sanity_secs': None,
        'max_cap_retries': None,
        'num_accounts': 2,
    }
    base.update(kw)
    return RetryPolicy(**base)


def _ok() -> AgentResult:
    return _result(success=True, output='done', cost_usd=1.0, turns=4)


def _cap() -> AgentResult:
    return _result(output=REAL_CLI_CAP_HIT_MESSAGES[2], cost_usd=0.0, turns=1)


def _auth(status: int = 401) -> AgentResult:
    return _result(output='Error: Turn execution failed', api_error_status=status)


def _cli_rejected() -> AgentResult:
    return _result(stderr=CLI_REJECTED_STDERR, cost_usd=0.0, turns=0, duration_ms=2100)


def _wedge() -> AgentResult:
    return _result(timed_out=True, transcript_turns=0, turns=0, cost_usd=0.0)


def _resume_rejected() -> AgentResult:
    return _result(stderr=RESUME_REJECTED_STDERR, cost_usd=0.0, turns=0)


def _timed_out_with_progress() -> AgentResult:
    return _result(timed_out=True, transcript_turns=7, turns=7, cost_usd=2.0)


def _server_error() -> AgentResult:
    return _result(output='API Error: 529 Overloaded', api_error_status=529, turns=1)


# ── row M ───────────────────────────────────────────────────────────────────


class TestRowMcpConnectFailed:
    @pytest.mark.parametrize(
        'verdict', [AccountVerdict.CAPPED, AccountVerdict.AUTH_FAILED, AccountVerdict.NOT_ACCOUNT],
    )
    def test_a_failed_mcp_connect_is_returned_whatever_the_outcome(self, verdict) -> None:
        result = dataclasses.replace(
            _cap(), failed_mcp_servers=(FailedMcpServer('plan-tools', 'CONNECT_TIMEOUT'),),
        )
        step = decide(_decision(result, verdict), _facts(result, armed=True), _policy())
        assert step == Return(ReturnReason.MCP_CONNECT_FAILED)


# ── rows 0-2 ────────────────────────────────────────────────────────────────


class TestAuthAndModelRows:
    def test_row0_auth_on_a_call_that_spends_no_pool_account_is_returned(self) -> None:
        result = _auth()
        step = decide(_decision(result), _facts(result, leases_account=False), _policy())
        assert step == Return(ReturnReason.FOREIGN_CREDENTIAL_REJECTED)

    @pytest.mark.parametrize('status', [401, 403])
    def test_row1_an_auth_failed_account_fails_over(self, status: int) -> None:
        result = _auth(status)
        step = decide(_decision(result, AccountVerdict.AUTH_FAILED), _facts(result), _policy())
        assert step == RetryFresh(FreshReason.AUTH_FAILOVER)

    def test_row2_model_not_found_is_returned(self) -> None:
        result = _result(output='model not found', api_error_status=404)
        step = decide(_decision(result), _facts(result, armed=True), _policy())
        assert step == Return(ReturnReason.MODEL_NOT_FOUND)


# ── row 3 ───────────────────────────────────────────────────────────────────


class TestRowCliRejection:
    def test_a_first_rejection_retries_fresh(self) -> None:
        result = _cli_rejected()
        step = decide(_decision(result), _facts(result), _policy())
        assert step == RetryFresh(FreshReason.CLI_REJECTION)

    def test_a_second_rejection_is_returned(self) -> None:
        result = _cli_rejected()
        step = decide(_decision(result), _facts(result, cli_rejections_used=1), _policy())
        assert step == Return(ReturnReason.CLI_REJECTION_SPENT)

    def test_the_synthetic_overlap_with_a_resume_rejection_takes_row3(self) -> None:
        result = _result(
            stderr=f'{CLI_REJECTED_STDERR}\n{RESUME_REJECTED_STDERR}', cost_usd=0.0, turns=0,
        )
        step = decide(_decision(result), _facts(result, armed=True), _policy())
        assert step == RetryFresh(FreshReason.CLI_REJECTION)


# ── row 4 ───────────────────────────────────────────────────────────────────


class TestRowWedge:
    def test_an_armed_wedge_retries_fresh(self) -> None:
        result = _wedge()
        step = decide(_decision(result), _facts(result, armed=True), _policy())
        assert step == RetryFresh(FreshReason.WEDGED_RESUME)

    def test_an_unarmed_wedge_is_returned(self) -> None:
        result = _wedge()
        step = decide(_decision(result), _facts(result), _policy())
        assert step == Return(ReturnReason.FINISHED)


# ── row 5 ───────────────────────────────────────────────────────────────────


class TestRowBackendWindow:
    @pytest.mark.parametrize(
        ('resets_at', 'seconds'),
        [
            # A passed reset keeps the doubling floor: 5s * 2**(3-1).
            (NOW - timedelta(minutes=5), 20.0),
            (NOW + timedelta(minutes=30), 1800.0),
            (None, 20.0),
        ],
        ids=['reset-passed', 'reset-ahead', 'no-reset'],
    )
    def test_a_backend_cap_waits_its_window_then_retries_fresh(self, resets_at, seconds) -> None:
        result = _result(output='usage limit reached', cost_usd=0.0)
        decision = Decision(CapHit(resets_at=resets_at, reason='codex'), AccountVerdict.NOT_ACCOUNT, '', None)
        step = decide(
            decision, _facts(result, backend='codex', leases_account=False, cap_hits=2), _policy(),
        )
        assert step == Wait(seconds=seconds, then=Then.FRESH, cap_hits=3)

    def test_the_count_bound_gives_up(self) -> None:
        result = _cap()
        decision = Decision(CapHit(resets_at=None, reason='c'), AccountVerdict.NOT_ACCOUNT, '', None)
        step = decide(
            decision, _facts(result, leases_account=False, cap_hits=2), _policy(max_cap_retries=3),
        )
        assert isinstance(step, GiveUp)
        assert '3' in step.why and step.cap_hits == 3

    def test_the_wall_clock_bound_gives_up(self) -> None:
        result = _cap()
        decision = Decision(CapHit(resets_at=None, reason='c'), AccountVerdict.NOT_ACCOUNT, '', None)
        step = decide(
            decision,
            _facts(result, leases_account=False, elapsed_secs=61.0),
            _policy(cap_wait_sanity_secs=60.0),
        )
        assert isinstance(step, GiveUp)
        assert step.elapsed_secs == 61.0

    def test_an_ungated_cap_waits_its_window_then_resumes_if_eligible(self) -> None:
        result = _cap()
        decision = _decision(result)
        assert isinstance(decision.outcome, CapHit)
        assert decision.outcome.resets_at is not None
        # REAL_CLI_CAP_HIT_MESSAGES[2] names a reset 3h after the moment it
        # was classified; observe it then so the expected wait is exact.
        observed_at = decision.outcome.resets_at - timedelta(hours=3)
        step = decide(decision, _facts(result, observed_at=observed_at), _policy())
        assert step == Wait(seconds=10800.0, then=Then.RESUME_IF_ELIGIBLE, cap_hits=1)

    def test_an_unattributed_cap_waits_its_window_then_resumes_if_eligible(self) -> None:
        result = _cap()
        decision = _decision(result, AccountVerdict.UNATTRIBUTED_CAP)
        assert isinstance(decision.outcome, CapHit)
        assert decision.outcome.resets_at is not None
        observed_at = decision.outcome.resets_at - timedelta(hours=3)
        step = decide(decision, _facts(result, observed_at=observed_at), _policy())
        assert step == Wait(seconds=10800.0, then=Then.RESUME_IF_ELIGIBLE, cap_hits=1)

    def test_an_ungated_non_pool_backend_cap_retries_fresh(self) -> None:
        result = _result(output='You have hit your usage limit.', cost_usd=0.0)
        decision = _decision(result, backend='codex')
        assert isinstance(decision.outcome, CapHit)
        step = decide(
            decision,
            _facts(result, backend='codex', leases_account=False),
            _policy(),
        )
        assert step == Wait(seconds=5.0, then=Then.FRESH, cap_hits=1)

    def test_a_long_run_of_hits_stays_at_the_cap_and_never_overflows(self) -> None:
        # Unbounded patience (the default 14-day park) on a backend that names
        # no reset reaches thousands of hits at 300 s each; 5.0 * 2**1024
        # raised OverflowError before the doublings were clamped.
        result = _result(output='You have hit your usage limit.', cost_usd=0.0)
        step = decide(
            _decision(result, backend='codex'),
            _facts(result, backend='codex', leases_account=False, cap_hits=4000),
            _policy(),
        )
        assert step == Wait(seconds=300.0, then=Then.FRESH, cap_hits=4001)

    @pytest.mark.parametrize(
        'verdict',
        [AccountVerdict.NOT_ACCOUNT, AccountVerdict.UNATTRIBUTED_CAP],
        ids=['ungated', 'unattributed'],
    )
    def test_the_count_bound_gives_up_ungated_or_unattributed(self, verdict) -> None:
        result = _cap()
        step = decide(
            _decision(result, verdict), _facts(result), _policy(max_cap_retries=1),
        )
        assert isinstance(step, GiveUp)
        assert 'max cap-retries bound (1)' in step.why and step.cap_hits == 1

    @pytest.mark.parametrize(
        'verdict',
        [AccountVerdict.NOT_ACCOUNT, AccountVerdict.UNATTRIBUTED_CAP],
        ids=['ungated', 'unattributed'],
    )
    def test_the_wall_clock_bound_gives_up_ungated_or_unattributed(self, verdict) -> None:
        result = _cap()
        step = decide(
            _decision(result, verdict),
            _facts(result, elapsed_secs=61.0),
            _policy(cap_wait_sanity_secs=60.0),
        )
        assert isinstance(step, GiveUp)
        assert 'cap-wait sanity bound' in step.why and step.elapsed_secs == 61.0


# ── row 6 ───────────────────────────────────────────────────────────────────


class TestRowPoolCap:
    @pytest.mark.parametrize(
        ('num_accounts', 'hits_before', 'seconds'),
        [
            (1, 0, 5.0),
            (1, 1, 10.0),
            (1, 2, 20.0),
            (1, 6, 300.0),
            (1, 20, 300.0),
            (3, 0, 5.0),
            (3, 2, 5.0),
            (3, 3, 10.0),
            (3, 5, 10.0),
            (3, 6, 20.0),
        ],
    )
    def test_the_cooldown_doubles_per_full_cycle_up_to_300s(
        self, num_accounts: int, hits_before: int, seconds: float,
    ) -> None:
        result = _cap()
        step = decide(
            _decision(result, AccountVerdict.CAPPED),
            _facts(result, cap_hits=hits_before),
            _policy(num_accounts=num_accounts),
        )
        assert step == Wait(seconds=seconds, then=Then.RESUME_IF_ELIGIBLE, cap_hits=hits_before + 1)

    def test_the_count_bound_is_checked_first(self) -> None:
        result = _cap()
        step = decide(
            _decision(result, AccountVerdict.CAPPED),
            _facts(result, cap_hits=4, elapsed_secs=1000.0),
            _policy(max_cap_retries=5, cap_wait_sanity_secs=10.0),
        )
        assert isinstance(step, GiveUp)
        assert 'max cap-retries bound (5)' in step.why
        assert (step.cap_hits, step.elapsed_secs) == (5, 1000.0)

    def test_below_the_count_bound_keeps_waiting(self) -> None:
        result = _cap()
        step = decide(
            _decision(result, AccountVerdict.CAPPED),
            _facts(result, cap_hits=3),
            _policy(max_cap_retries=5),
        )
        assert isinstance(step, Wait)

    def test_the_wall_clock_bound_gives_up(self) -> None:
        result = _cap()
        step = decide(
            _decision(result, AccountVerdict.CAPPED),
            _facts(result, elapsed_secs=11.0),
            _policy(cap_wait_sanity_secs=10.0),
        )
        assert isinstance(step, GiveUp)
        assert 'cap-wait sanity bound' in step.why

    def test_no_bounds_never_give_up(self) -> None:
        result = _cap()
        step = decide(
            _decision(result, AccountVerdict.CAPPED),
            _facts(result, cap_hits=10_000, elapsed_secs=10.0**9),
            _policy(),
        )
        assert isinstance(step, Wait)


# ── rows 7-10 ───────────────────────────────────────────────────────────────


class TestTerminalAndResumeRows:
    @pytest.mark.parametrize('armed', [False, True])
    def test_row7_a_server_error_is_returned(self, armed: bool) -> None:
        result = _server_error()
        step = decide(_decision(result), _facts(result, armed=armed), _policy())
        assert step == Return(ReturnReason.SERVER_ERROR)

    def test_row8_an_armed_resume_that_progressed_is_returned(self) -> None:
        result = _timed_out_with_progress()
        step = decide(_decision(result), _facts(result, armed=True), _policy())
        assert step == Return(ReturnReason.TIMED_OUT_WITH_PROGRESS)

    def test_row9_an_armed_rejected_resume_retries_fresh(self) -> None:
        result = _resume_rejected()
        step = decide(_decision(result), _facts(result, armed=True), _policy())
        assert step == RetryFresh(FreshReason.RESUME_REJECTED)

    def test_row9_unarmed_is_returned(self) -> None:
        result = _resume_rejected()
        step = decide(_decision(result), _facts(result), _policy())
        assert step == Return(ReturnReason.FINISHED)

    @pytest.mark.parametrize(
        ('result', 'verdict', 'armed', 'reason'),
        [
            (_ok(), AccountVerdict.SERVED, True, ReturnReason.FINISHED),
            (
                _result(output=REAL_CLI_NEAR_CAP_MESSAGES[0], cost_usd=0.0, turns=1),
                AccountVerdict.NOT_ACCOUNT, False, ReturnReason.FINISHED,
            ),
            (
                _result(output='something broke', cost_usd=1.0, turns=3),
                AccountVerdict.NOT_ACCOUNT, True, ReturnReason.RESUME_FAILED,
            ),
        ],
        ids=['served', 'near-cap', 'failed-resume'],
    )
    def test_row10_everything_else_is_returned(self, result, verdict, armed, reason) -> None:
        step = decide(_decision(result, verdict), _facts(result, armed=armed), _policy())
        assert step == Return(reason)

    @pytest.mark.parametrize('armed', [False, True])
    def test_row10_a_rejection_with_its_retry_spent_is_named_so_armed_or_not(
        self, armed: bool,
    ) -> None:
        result = _cli_rejected()
        step = decide(
            _decision(result), _facts(result, armed=armed, cli_rejections_used=1), _policy(),
        )
        assert step == Return(ReturnReason.CLI_REJECTION_SPENT)


# ── ungated ─────────────────────────────────────────────────────────────────


class TestUngated:
    def test_an_ungated_cap_is_waited_out(self) -> None:
        result = _cap()
        decision = Decision(
            classify_invocation(result, strict_confirm=True), AccountVerdict.NOT_ACCOUNT, '', None,
        )
        assert isinstance(decision.outcome, CapHit)
        assert decision.outcome.resets_at is not None
        observed_at = decision.outcome.resets_at - timedelta(hours=3)
        step = decide(decision, _facts(result, observed_at=observed_at), _policy())
        assert step == Wait(seconds=10800.0, then=Then.RESUME_IF_ELIGIBLE, cap_hits=1)

    def test_an_ungated_rejected_resume_retries_fresh(self) -> None:
        result = _resume_rejected()
        step = decide(_decision(result), _facts(result, armed=True), _policy())
        assert step == RetryFresh(FreshReason.RESUME_REJECTED)


# ── purity ──────────────────────────────────────────────────────────────────


class TestPurity:
    def test_the_same_inputs_give_equal_steps(self) -> None:
        result = _cap()
        args = (_decision(result, AccountVerdict.CAPPED), _facts(result, cap_hits=1), _policy())
        assert decide(*args) == decide(*args)

    @pytest.mark.parametrize(
        'step',
        [
            Return(ReturnReason.FINISHED),
            RetryFresh(FreshReason.CLI_REJECTION),
            Wait(seconds=5.0, then=Then.FRESH, cap_hits=1),
            GiveUp(why='x', cap_hits=1, elapsed_secs=2.0),
        ],
    )
    def test_steps_are_frozen(self, step) -> None:
        field = dataclasses.fields(step)[0].name if dataclasses.fields(step) else 'anything'
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(step, field, None)

    def test_facts_and_policy_are_frozen(self) -> None:
        for obj, field in ((_facts(_ok()), 'cap_hits'), (_policy(), 'num_accounts')):
            with pytest.raises(dataclasses.FrozenInstanceError):
                setattr(obj, field, 3)
