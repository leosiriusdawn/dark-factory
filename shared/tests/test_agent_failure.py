"""Tests for shared.agent_failure: how a failed agent run is classified and reported.

``classify_agent_failure`` names the kind of a failed ``AgentResult`` (and
projects it from the invocation outcome); ``build_failure_message`` renders
it for the caller.  Pure in-memory: nothing is spawned.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest

from shared.agent_failure import AgentFailureKind, build_failure_message, classify_agent_failure
from shared.cli_result import AgentResult, CliSubtype, classify_cap_kill
from shared.cost_store import CapReason
from shared.invocation_outcome import classify_invocation

pytestmark = pytest.mark.medium


class TestClassifyAgentFailure:
    """Regression coverage for the classifier added to stop empty-output
    escalations from being indistinguishable from real tool crashes to the
    steward.  Ordering of rules matters: TIMED_OUT is checked before MAX_TURNS,
    and API_ERROR before EMPTY_OUTPUT."""

    def test_classify_agent_failure_success(self):
        """A successful result is classified as SUCCESS regardless of other signals."""
        result = AgentResult(success=True, output='done', subtype='success', turns=3)
        cls = classify_agent_failure(result)
        assert cls.kind is AgentFailureKind.SUCCESS
        # diagnostic still populated so upstream logging never loses signal
        assert 'turns=3' in cls.diagnostic_detail

    def test_classify_agent_failure_max_turns(self):
        """subtype=error_max_turns with empty output → MAX_TURNS."""
        result = AgentResult(
            success=False, output='', subtype='error_max_turns',
            turns=75, output_tokens=12345,
        )
        cls = classify_agent_failure(result)
        assert cls.kind is AgentFailureKind.MAX_TURNS
        assert '75 turns' in cls.summary
        assert 'output_tokens=12345' in cls.summary

    def test_classify_agent_failure_empty_output(self):
        """subtype=error_empty_output → EMPTY_OUTPUT (distinct from MAX_TURNS)."""
        result = AgentResult(
            success=False, output='', subtype='error_empty_output', turns=1,
        )
        cls = classify_agent_failure(result)
        assert cls.kind is AgentFailureKind.EMPTY_OUTPUT

    def test_classify_agent_failure_api_error(self):
        """api_error_status populated → API_ERROR with status in summary."""
        result = AgentResult(
            success=False, output='Overloaded', subtype='',
            api_error_status=529,
        )
        cls = classify_agent_failure(result)
        assert cls.kind is AgentFailureKind.API_ERROR
        assert '529' in cls.summary

    def test_classify_agent_failure_timed_out(self):
        """timed_out=True beats error subtypes — wall-clock kill dominates."""
        result = AgentResult(
            success=False, output='', subtype='error_max_turns',
            turns=50, duration_ms=1_800_000, timed_out=True,
        )
        cls = classify_agent_failure(result)
        assert cls.kind is AgentFailureKind.TIMED_OUT
        assert '1800000ms' in cls.summary

    def test_classify_agent_failure_timed_out_diagnostic_has_transcript_turns(self):
        """diagnostic_detail always includes a transcript_turns= line (task
        2360 fix #3) so the raw signal is never lost even when the summary
        wording changes."""
        result = AgentResult(
            success=False, output='', subtype='error_timeout_killed_with_progress',
            duration_ms=1_200_000, timed_out=True, transcript_turns=13,
        )
        cls = classify_agent_failure(result)
        assert 'transcript_turns=13' in cls.diagnostic_detail

    def test_classify_agent_failure_timed_out_with_progress_summary_is_truthful(self):
        """TIMED_OUT summary for a PRODUCTIVE timeout (transcript_turns>0)
        states the turn count and calls out that real work was done —
        truthful reporting instead of a fabricated 'no work done' (reify-4827).
        """
        result = AgentResult(
            success=False, output='', subtype='error_timeout_killed_with_progress',
            duration_ms=1_200_000, timed_out=True, transcript_turns=13,
        )
        cls = classify_agent_failure(result)
        assert '1200000ms' in cls.summary
        assert '13' in cls.summary
        assert 'transcript turns' in cls.summary
        assert 'productive' in cls.summary.lower()
        assert 'not a wedge' in cls.summary.lower()

    def test_classify_agent_failure_timed_out_zero_turns_summary_is_wedge(self):
        """TIMED_OUT summary with transcript_turns==0 uses wedge phrasing —
        distinct from the productive case, never claims productivity."""
        result = AgentResult(
            success=False, output='', subtype='error_empty_output',
            duration_ms=300_000, timed_out=True, transcript_turns=0,
        )
        cls = classify_agent_failure(result)
        assert '300000ms' in cls.summary
        assert 'wedge' in cls.summary.lower()
        assert 'productive' not in cls.summary.lower()

    def test_classify_agent_failure_timed_out_none_turns_summary_is_wedge(self):
        """TIMED_OUT summary with transcript_turns=None (transcript unreadable)
        also uses wedge phrasing — conservative degrade, never fabricates
        'productive' without evidence."""
        result = AgentResult(
            success=False, output='', subtype='error_empty_output',
            duration_ms=300_000, timed_out=True, transcript_turns=None,
        )
        cls = classify_agent_failure(result)
        assert '300000ms' in cls.summary
        assert 'wedge' in cls.summary.lower()
        assert 'productive' not in cls.summary.lower()

    def test_timed_out_zero_turns_summary_does_not_claim_the_count_is_unknown(self):
        result = AgentResult(
            success=False, output='', duration_ms=300_000, timed_out=True, transcript_turns=0,
        )
        summary = classify_agent_failure(result).summary
        assert 'no transcript turns' in summary
        assert 'unknown' not in summary

    def test_timed_out_unreadable_transcript_summary_says_the_count_is_unknown(self):
        result = AgentResult(
            success=False, output='', duration_ms=300_000, timed_out=True, transcript_turns=None,
        )
        summary = classify_agent_failure(result).summary
        assert 'unreadable' in summary
        assert 'unknown' in summary
        assert 'wedge' in summary
        assert 'productive' not in summary

    def test_killed_run_proc_tree_reaches_the_diagnostic_detail_verbatim(self):
        proc_tree = 'PID PPID S WCHAN COMM CMDLINE\n123 1 S ep_poll claude claude --print'
        result = AgentResult(
            success=False, output='', duration_ms=120_000, timed_out=True,
            transcript_turns=0, proc_tree=proc_tree,
        )
        detail = classify_agent_failure(result).diagnostic_detail
        assert f'proc_tree:\n{proc_tree}' in detail

    def test_no_proc_tree_line_without_a_snapshot(self):
        result = AgentResult(success=False, output='', subtype='error_empty_output', proc_tree='')
        assert 'proc_tree' not in classify_agent_failure(result).diagnostic_detail

    def test_oversized_proc_tree_is_head_capped_with_a_truncation_marker(self):
        cap = 4000
        dropped = 1234
        proc_tree = 'PID PPID S WCHAN COMM CMDLINE\n' + 'x' * (cap + dropped - 30)
        assert len(proc_tree) == cap + dropped
        result = AgentResult(
            success=False, output='', timed_out=True, transcript_turns=0, proc_tree=proc_tree,
        )
        detail = classify_agent_failure(result).diagnostic_detail
        assert f'proc_tree:\n{proc_tree[:cap]}\n' in detail
        assert proc_tree[: cap + 1] not in detail
        assert f'[proc_tree truncated: {dropped} more chars]' in detail


class TestClassifyAgentFailureOutcomeProjection:
    """Pin the DD-3 projection: classify_agent_failure derives its verdict
    from a single classify_invocation call (task beta consumer-rewire), while
    preserving every branch InvocationOutcome does not model.

    The ``spy_classify.called`` assertions are RED today — classify_agent_failure
    does not call classify_invocation at all yet — and turn GREEN once step-8's
    re-derivation lands. The plain ``kind is`` assertions are contract locks:
    they already hold today and must keep holding after the derivation change
    — in particular, guarding against the API_ERROR branch being wrongly
    narrowed to AuthFailed-only, since classify_invocation's AuthFailed only
    covers {401, 403}, never 429/5xx.
    """

    def test_success_consistent_with_ok_outcome(self):
        """result.success=True (classify_invocation -> OK) => kind SUCCESS,
        and the verdict is actually derived via classify_invocation."""
        result = AgentResult(success=True, output='done', subtype='success', turns=3)
        with patch('shared.agent_failure.classify_invocation',
                   wraps=classify_invocation) as spy_classify:
            cls = classify_agent_failure(result)
        assert cls.kind is AgentFailureKind.SUCCESS
        assert spy_classify.called, (
            'classify_agent_failure must derive SUCCESS via classify_invocation (OK)'
        )

    @pytest.mark.parametrize('status', [401, 403])
    def test_401_403_consistent_with_auth_failed_outcome(self, status):
        """api_error_status in {401, 403} (classify_invocation -> AuthFailed)
        => kind API_ERROR, and the verdict is actually derived via
        classify_invocation."""
        result = AgentResult(
            success=False, output='Unauthorized', subtype='', api_error_status=status,
        )
        with patch('shared.agent_failure.classify_invocation',
                   wraps=classify_invocation) as spy_classify:
            cls = classify_agent_failure(result)
        assert cls.kind is AgentFailureKind.API_ERROR
        assert spy_classify.called, (
            'classify_agent_failure must derive API_ERROR via classify_invocation (AuthFailed)'
        )

    def test_non_4xx_api_error_status_still_api_error(self):
        """A non-401/403 api_error_status (e.g. 500 — classify_invocation does
        NOT tag this AuthFailed) must still classify as API_ERROR: this rule
        is an AgentResult-field read InvocationOutcome does not model, and
        must survive the derivation change as a superset of AuthFailed."""
        result = AgentResult(
            success=False, output='Internal error', subtype='', api_error_status=500,
        )
        cls = classify_agent_failure(result)
        assert cls.kind is AgentFailureKind.API_ERROR

    def test_max_turns_preserved(self):
        """subtype=='error_max_turns' => MAX_TURNS — not modelled by
        InvocationOutcome, must be preserved as a direct AgentResult-field read."""
        result = AgentResult(
            success=False, output='', subtype='error_max_turns',
            turns=75, output_tokens=12345,
        )
        cls = classify_agent_failure(result)
        assert cls.kind is AgentFailureKind.MAX_TURNS

    def test_empty_output_preserved(self):
        """subtype=='error_empty_output' => EMPTY_OUTPUT — not modelled by
        InvocationOutcome, must be preserved as a direct AgentResult-field read."""
        result = AgentResult(
            success=False, output='', subtype='error_empty_output', turns=1,
        )
        cls = classify_agent_failure(result)
        assert cls.kind is AgentFailureKind.EMPTY_OUTPUT

    def test_schema_salvaged_preserved(self):
        """schema_salvaged=True => STRUCTURAL — not modelled by
        InvocationOutcome, must be preserved as a direct AgentResult-field read."""
        result = AgentResult(
            success=False, output='', subtype='', schema_salvaged=True,
        )
        cls = classify_agent_failure(result)
        assert cls.kind is AgentFailureKind.STRUCTURAL

    def test_timed_out_preserved(self):
        """timed_out=True => TIMED_OUT — not modelled by InvocationOutcome,
        must be preserved as a direct AgentResult-field read (and still beats
        subtype-based rules, per the existing rule order)."""
        result = AgentResult(
            success=False, output='', subtype='error_max_turns',
            turns=50, duration_ms=1_800_000, timed_out=True,
        )
        cls = classify_agent_failure(result)
        assert cls.kind is AgentFailureKind.TIMED_OUT


class TestClassifyAgentFailureBudget:
    """A run ended by the CLI's own ``--max-budget-usd`` ceiling classifies
    BUDGET, ranked like MAX_TURNS: below the wall-clock rule, above every
    status heuristic, because a budget abort proves the API accepted the
    request and billed real tokens."""

    def test_kind_value_is_the_census_token(self):
        assert AgentFailureKind.BUDGET == 'budget'

    def test_budget_abort_classifies_budget(self):
        result = AgentResult(
            success=False, output='', subtype=CliSubtype.ERROR_MAX_BUDGET_USD,
            turns=40, cost_usd=5.01,
        )
        cls = classify_agent_failure(result)
        assert cls.kind is AgentFailureKind.BUDGET
        assert '5.01' in cls.summary
        assert '40' in cls.summary
        assert not cls.summary.startswith('agent API error: HTTP')
        assert 'no specific failure signal' not in cls.summary

    def test_success_still_short_circuits(self):
        result = AgentResult(
            success=True, output='done', subtype=CliSubtype.ERROR_MAX_BUDGET_USD,
            turns=40, cost_usd=5.01,
        )
        assert classify_agent_failure(result).kind is AgentFailureKind.SUCCESS

    def test_timed_out_outranks_budget(self):
        result = AgentResult(
            success=False, output='', subtype=CliSubtype.ERROR_MAX_BUDGET_USD,
            timed_out=True, duration_ms=600_000, transcript_turns=0,
        )
        assert classify_agent_failure(result).kind is AgentFailureKind.TIMED_OUT

    def test_budget_outranks_404_model_not_found(self):
        result = AgentResult(
            success=False, output='', subtype=CliSubtype.ERROR_MAX_BUDGET_USD,
            cost_usd=1.0, api_error_status=404,
        )
        assert classify_agent_failure(result).kind is AgentFailureKind.BUDGET

    @pytest.mark.parametrize('status', [401, 429])
    def test_budget_outranks_non_5xx_api_error_status(self, status):
        result = AgentResult(
            success=False, output='', subtype=CliSubtype.ERROR_MAX_BUDGET_USD,
            cost_usd=1.0, api_error_status=status,
        )
        assert classify_agent_failure(result).kind is AgentFailureKind.BUDGET

    def test_agrees_with_classify_cap_kill(self):
        result = AgentResult(
            success=False, output='', subtype=CliSubtype.ERROR_MAX_BUDGET_USD, cost_usd=1.0,
        )
        assert classify_cap_kill(result, budget_usd=None, max_turns=None) is CapReason.BUDGET
        assert classify_agent_failure(result).kind is AgentFailureKind.BUDGET


class TestBuildFailureMessage:
    """Tests for the build_failure_message formatting helper."""

    def test_build_failure_message_delegates_to_classifier(self):
        """Wrapper prepends '{label} failed: ' and joins classifier summary + diagnostic_detail
        with '\\n' — the classifier's literal output is tested in TestClassifyAgentFailure."""
        result = AgentResult(
            success=False, output='', subtype='error_max_turns', turns=75,
        )
        cls = classify_agent_failure(result)
        msg = build_failure_message('Claude CLI agent', result)
        assert msg == f'Claude CLI agent failed: {cls.summary}\n{cls.diagnostic_detail}'

    def test_build_failure_message_label_is_prefix(self):
        """The label argument is preserved verbatim before ' failed: '."""
        result = AgentResult(success=False, output='', subtype='error_unexpected')
        for label in ('Reconciliation agent (claude-opus-4)', 'arbitrary-label-123'):
            msg = build_failure_message(label, result)
            assert msg.startswith(f'{label} failed: '), (
                f'Expected message to start with {label!r} + " failed: ", got {msg[:100]!r}'
            )
