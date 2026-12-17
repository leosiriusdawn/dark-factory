"""Tests for cli_invoke cap-hit retry backoff and CostStore instrumentation."""

from __future__ import annotations

import itertools
import json
import logging
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from _claude_runner_fixtures import (
    CLAUDE_VALID_JSON_STDOUT,
    make_subprocess_result,
    no_swallowed_hook_errors,  # noqa: F401 — re-export: pytest fixture
)

from shared.cap_markers import REAL_CLI_CAP_HIT_MESSAGES
from shared.cli_invoke import (
    _CAP_HIT_COOLDOWN_SECS,
    _MAX_CAP_COOLDOWN_SECS,
    BUDGET_EXHAUSTED_SUBTYPE,
    CAP_HIT_RESUME_PROMPT,
    AgentFailureKind,
    AgentResult,
    SubprocessResult,
    build_failure_message,
    classify_agent_failure,
    classify_cap_kill,
    invoke_with_cap_retry,
    is_timed_out_with_progress,
    is_zero_output_timeout,
    parse_claude_output,
)
from shared.cost_store import CapReason
from shared.invocation_outcome import classify_invocation
from shared.testing import make_gate_mock
from shared.testing_resume_rejection import measured_resume_rejection
from shared.transcript import (
    count_transcript_turns,
    detect_transcript_model_id,
    read_transcript_records,
    transcript_model_id_for_session,
)

pytestmark = pytest.mark.medium


def _make_result(**overrides: Any) -> AgentResult:
    # dict[str, Any] is intentional: AgentResult fields have heterogeneous
    # types and spreading a concrete dict[str, <union>] defeats pyright's
    # per-parameter type checking at the ** call site.
    defaults: dict[str, Any] = {
        'success': True, 'output': 'ok', 'cost_usd': 0.5, 'stderr': '',
    }
    defaults.update(overrides)
    return AgentResult(**defaults)


def _make_cap_result(**overrides: Any) -> AgentResult:
    """A genuine cap: the CLI reports it as a failed turn carrying the banner."""
    defaults: dict[str, Any] = {
        'success': False, 'output': REAL_CLI_CAP_HIT_MESSAGES[0],
    }
    defaults.update(overrides)
    return _make_result(**defaults)


class TestAgentResultAccountNameField:

    def test_account_name_field_defaults_empty(self):
        """AgentResult has account_name field that defaults to empty string."""
        result = AgentResult(success=True, output='ok')
        assert result.account_name == ''


class TestAgentResultTimedOutField:

    def test_agent_result_has_timed_out_field_defaults_false(self):
        """AgentResult has timed_out field that defaults to False."""
        result = AgentResult(success=True, output='ok')
        assert result.timed_out is False


class TestSubprocessResultTimedOutField:

    def test_subprocess_result_has_timed_out_field_defaults_false(self):
        """SubprocessResult has timed_out field that defaults to False."""
        result = SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=0)
        assert result.timed_out is False


@pytest.mark.asyncio
class TestAccountNameThreading:

    async def test_account_name_set_from_usage_gate(self):
        """account_name is stamped from usage_gate.active_account_name on success."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(return_value='token-a'),
            active_account_name='acct-a',
        )

        result = _make_result()

        with patch(
            'shared.cli_invoke.invoke_claude_agent',
            new_callable=AsyncMock,
            return_value=result,
        ):
            got = await invoke_with_cap_retry(gate, 'test-label', prompt='hi')

        assert got.account_name == 'acct-a'

    async def test_account_name_none_coerced_to_empty(self):
        """When active_account_name is None, result.account_name is ''."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(return_value='token-a'),
            active_account_name=None,
        )

        result = _make_result()

        with patch(
            'shared.cli_invoke.invoke_claude_agent',
            new_callable=AsyncMock,
            return_value=result,
        ):
            got = await invoke_with_cap_retry(gate, 'test-label', prompt='hi')

        assert got.account_name == ''

    async def test_account_name_reflects_failover_account(self):
        """After cap hit + failover, account_name reflects the retry account."""
        from unittest.mock import PropertyMock

        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=['token-a', 'token-b']),
            detect_cap_hit=MagicMock(side_effect=[True, False]),
        )
        # active_account_name is read on each loop iteration (slot
        # __aenter__ captures it, and the cap-hit path logs it).
        type(gate).active_account_name = PropertyMock(
            side_effect=['acct-a', 'acct-b', 'acct-b', 'acct-b'],
        )

        result = _make_result()

        with (
            patch(
                'shared.cli_invoke.invoke_claude_agent',
                new_callable=AsyncMock,
                side_effect=[_make_cap_result(), result],
            ),
            patch('shared.cli_invoke.asyncio') as mock_asyncio,
        ):
            mock_asyncio.sleep = AsyncMock()
            got = await invoke_with_cap_retry(gate, 'test-label', prompt='hi')

        assert got.account_name == 'acct-b'


@pytest.mark.asyncio
class TestAccountNameNoGate:

    async def test_account_name_empty_without_gate(self):
        """When usage_gate=None, result.account_name is ''."""
        result = _make_result()

        with patch(
            'shared.cli_invoke.invoke_claude_agent',
            new_callable=AsyncMock,
            return_value=result,
        ):
            got = await invoke_with_cap_retry(None, 'test-label', prompt='hi')

        assert got.account_name == ''


@pytest.mark.asyncio
class TestCapHitBackoff:

    async def test_sleeps_before_retry_on_cap_hit(self):
        """invoke_with_cap_retry sleeps _CAP_HIT_COOLDOWN_SECS on cap hit."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=['token-a', 'token-b']),
            detect_cap_hit=MagicMock(side_effect=[True, False]),
            active_account_name='acct-b',
        )

        result = _make_result()

        with (
            patch(
                'shared.cli_invoke.invoke_claude_agent',
                new_callable=AsyncMock,
                side_effect=[_make_cap_result(), result],
            ) as mock_invoke,
            patch('shared.cli_invoke.asyncio') as mock_asyncio,
        ):
            mock_asyncio.sleep = AsyncMock()
            got = await invoke_with_cap_retry(gate, 'test-label', prompt='hi')

            mock_asyncio.sleep.assert_called_once_with(_CAP_HIT_COOLDOWN_SECS)
            assert mock_invoke.call_count == 2
            assert got.success is True

    async def test_no_sleep_when_no_cap_hit(self):
        """No sleep when invocation succeeds on first try."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(return_value='token-a'),
        )

        result = _make_result()

        with (
            patch(
                'shared.cli_invoke.invoke_claude_agent',
                new_callable=AsyncMock,
                return_value=result,
            ),
            patch('shared.cli_invoke.asyncio') as mock_asyncio,
        ):
            mock_asyncio.sleep = AsyncMock()
            got = await invoke_with_cap_retry(gate, 'test-label', prompt='hi')

            mock_asyncio.sleep.assert_not_called()
            assert got.success is True

    async def test_multiple_cap_hits_within_first_cycle_use_base_cooldown(self):
        """Cap hits within the first cycle through accounts use base cooldown."""
        gate = make_gate_mock(
            account_count=3,  # 3 accounts → first 3 hits are cycle 0
            before_invoke=AsyncMock(
                side_effect=['token-a', 'token-b', 'token-c'],
            ),
            detect_cap_hit=MagicMock(side_effect=[True, True, False]),
            active_account_name='next-acct',
        )

        result = _make_result()

        with (
            patch(
                'shared.cli_invoke.invoke_claude_agent',
                new_callable=AsyncMock,
                side_effect=[_make_cap_result()] * 2 + [result],
            ),
            patch('shared.cli_invoke.asyncio') as mock_asyncio,
        ):
            mock_asyncio.sleep = AsyncMock()
            await invoke_with_cap_retry(gate, 'test-label', prompt='hi')

            assert mock_asyncio.sleep.call_count == 2
            for call in mock_asyncio.sleep.call_args_list:
                assert call.args == (_CAP_HIT_COOLDOWN_SECS,)

    async def test_backoff_escalates_after_full_account_cycle(self):
        """Cooldown doubles after cycling through all accounts once."""
        gate = make_gate_mock(
            account_count=2,  # 2 accounts → cycle boundary at hit 2
            before_invoke=AsyncMock(
                side_effect=['token-a', 'token-b', 'token-a', 'token-b'],
            ),
            # 3 cap hits then success: hits 1-2 are cycle 0 (5s), hit 3 is cycle 1 (10s)
            detect_cap_hit=MagicMock(side_effect=[True, True, True, False]),
            active_account_name='next-acct',
        )

        result = _make_result()

        with (
            patch(
                'shared.cli_invoke.invoke_claude_agent',
                new_callable=AsyncMock,
                side_effect=[_make_cap_result()] * 3 + [result],
            ),
            patch('shared.cli_invoke.asyncio') as mock_asyncio,
        ):
            mock_asyncio.sleep = AsyncMock()
            await invoke_with_cap_retry(gate, 'test-label', prompt='hi')

            assert mock_asyncio.sleep.call_count == 3
            sleeps = [call.args[0] for call in mock_asyncio.sleep.call_args_list]
            # Hits 1,2 → cycle 0 → 5s; hit 3 → cycle 1 → 10s
            assert sleeps == [5.0, 5.0, 10.0]

    async def test_backoff_caps_at_max(self):
        """Cooldown never exceeds _MAX_CAP_COOLDOWN_SECS."""
        # Need enough hits to exceed max: 5 * 2^6 = 320 > 300
        num_hits = 8
        gate = make_gate_mock(
            account_count=1,  # 1 account → every hit starts a new cycle
            before_invoke=AsyncMock(
                side_effect=['token-a'] * (num_hits + 1),
            ),
            detect_cap_hit=MagicMock(
                side_effect=[True] * num_hits + [False],
            ),
            active_account_name='acct-a',
        )

        result = _make_result()

        with (
            patch(
                'shared.cli_invoke.invoke_claude_agent',
                new_callable=AsyncMock,
                side_effect=[_make_cap_result()] * num_hits + [result],
            ),
            patch('shared.cli_invoke.asyncio') as mock_asyncio,
        ):
            mock_asyncio.sleep = AsyncMock()
            await invoke_with_cap_retry(gate, 'test-label', prompt='hi')

            sleeps = [call.args[0] for call in mock_asyncio.sleep.call_args_list]
            assert all(s <= _MAX_CAP_COOLDOWN_SECS for s in sleeps)
            # Last few should be capped at 300
            assert sleeps[-1] == _MAX_CAP_COOLDOWN_SECS


@pytest.mark.asyncio
class TestInvokeWithCapRetryCostStore:

    async def test_save_invocation_called_on_success(self):
        """save_invocation is awaited with correct args after successful invoke."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(return_value='token-a'),
            active_account_name='acct-a',
        )

        cost_store = MagicMock()
        cost_store.save_invocation = AsyncMock()

        result = _make_result(
            cost_usd=1.23, duration_ms=5000,
            input_tokens=100, output_tokens=200,
            cache_read_tokens=50, cache_create_tokens=10,
        )

        with patch(
            'shared.cli_invoke.invoke_claude_agent',
            new_callable=AsyncMock,
            return_value=result,
        ):
            await invoke_with_cap_retry(
                gate, 'test-label',
                cost_store=cost_store, run_id='run-1', task_id='t-1',
                project_id='proj-1', role='implementer',
                prompt='hi', model='sonnet',
            )

        cost_store.save_invocation.assert_awaited_once()
        call_kwargs = cost_store.save_invocation.call_args.kwargs
        assert call_kwargs['run_id'] == 'run-1'
        assert call_kwargs['task_id'] == 't-1'
        assert call_kwargs['project_id'] == 'proj-1'
        assert call_kwargs['role'] == 'implementer'
        assert call_kwargs['model'] == 'sonnet'
        assert call_kwargs['account_name'] == 'acct-a'
        assert call_kwargs['cost_usd'] == 1.23
        assert call_kwargs['input_tokens'] == 100
        assert call_kwargs['output_tokens'] == 200
        assert call_kwargs['cache_read_tokens'] == 50
        assert call_kwargs['cache_create_tokens'] == 10
        assert call_kwargs['duration_ms'] == 5000
        assert call_kwargs['capped'] is False
        assert 'started_at' in call_kwargs
        assert 'completed_at' in call_kwargs

    async def test_no_error_when_cost_store_none(self):
        """No CostStore-related errors when cost_store=None (default)."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(return_value='token-a'),
            active_account_name='acct-a',
        )

        result = _make_result()

        with patch(
            'shared.cli_invoke.invoke_claude_agent',
            new_callable=AsyncMock,
            return_value=result,
        ):
            got = await invoke_with_cap_retry(gate, 'test-label', prompt='hi')

        assert got.success is True

    async def test_save_invocation_error_swallowed(self, caplog):
        """save_invocation failure is logged but does not break the return."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(return_value='token-a'),
            active_account_name='acct-a',
        )

        cost_store = MagicMock()
        cost_store.save_invocation = AsyncMock(side_effect=RuntimeError('db error'))

        result = _make_result()

        with patch(
            'shared.cli_invoke.invoke_claude_agent',
            new_callable=AsyncMock,
            return_value=result,
        ), caplog.at_level(logging.WARNING):
            got = await invoke_with_cap_retry(
                gate, 'test-label',
                cost_store=cost_store, prompt='hi',
            )

        assert got.success is True
        assert 'Failed to save invocation cost' in caplog.text

    async def test_capped_false_on_successful_invocation(self):
        """capped=False on save_invocation even after prior cap hits."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=['token-a', 'token-b']),
            detect_cap_hit=MagicMock(side_effect=[True, False]),
            active_account_name='acct-b',
        )

        cost_store = MagicMock()
        cost_store.save_invocation = AsyncMock()
        cost_store.save_account_event = AsyncMock()

        result = _make_result()

        with (
            patch(
                'shared.cli_invoke.invoke_claude_agent',
                new_callable=AsyncMock,
                return_value=result,
            ),
            patch('shared.cli_invoke.asyncio') as mock_asyncio,
        ):
            mock_asyncio.sleep = AsyncMock()
            await invoke_with_cap_retry(
                gate, 'test-label',
                cost_store=cost_store, prompt='hi',
            )

        assert cost_store.save_invocation.call_args.kwargs['capped'] is False


@pytest.mark.asyncio
class TestCapHitResume:

    async def test_resume_session_id_passed_on_cap_hit(self):
        """Cap hit with session_id in result → second invoke uses --resume."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=['token-a', 'token-b']),
            detect_cap_hit=MagicMock(side_effect=[True, False]),
            active_account_name='acct-b',
        )

        capped_result = _make_cap_result(session_id='sess-123')
        ok_result = _make_result()

        with (
            patch(
                'shared.cli_invoke.invoke_claude_agent',
                new_callable=AsyncMock,
                side_effect=[capped_result, ok_result],
            ) as mock_invoke,
            patch('shared.cli_invoke.asyncio') as mock_asyncio,
        ):
            mock_asyncio.sleep = AsyncMock()
            await invoke_with_cap_retry(gate, 'test-label', prompt='do stuff')

            assert mock_invoke.call_count == 2
            second_call = mock_invoke.call_args_list[1]
            assert second_call.kwargs.get('resume_session_id') == 'sess-123'
            assert second_call.kwargs.get('prompt') == CAP_HIT_RESUME_PROMPT

    async def test_fresh_start_when_no_session_id(self):
        """Cap hit with empty session_id → second invoke uses original prompt."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=['token-a', 'token-b']),
            detect_cap_hit=MagicMock(side_effect=[True, False]),
            active_account_name='acct-b',
        )

        capped_result = _make_cap_result(session_id='')
        ok_result = _make_result()

        with (
            patch(
                'shared.cli_invoke.invoke_claude_agent',
                new_callable=AsyncMock,
                side_effect=[capped_result, ok_result],
            ) as mock_invoke,
            patch('shared.cli_invoke.asyncio') as mock_asyncio,
        ):
            mock_asyncio.sleep = AsyncMock()
            await invoke_with_cap_retry(gate, 'test-label', prompt='do stuff')

            second_call = mock_invoke.call_args_list[1]
            assert 'resume_session_id' not in second_call.kwargs
            assert second_call.kwargs.get('prompt') == 'do stuff'

    async def test_resume_failure_falls_back_to_fresh(self):
        """The CLI rejects the re-armed resume → retry with original prompt."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=['token-a', 'token-b', 'token-a']),
            detect_cap_hit=MagicMock(side_effect=[True, False, False]),
            active_account_name='acct-b',
        )

        capped_result = _make_cap_result(session_id='sess-123')
        failed_resume = measured_resume_rejection('sess-123')
        ok_result = _make_result()

        with (
            patch(
                'shared.cli_invoke.invoke_claude_agent',
                new_callable=AsyncMock,
                side_effect=[capped_result, failed_resume, ok_result],
            ) as mock_invoke,
            patch('shared.cli_invoke.asyncio') as mock_asyncio,
        ):
            mock_asyncio.sleep = AsyncMock()
            got = await invoke_with_cap_retry(gate, 'test-label', prompt='do stuff')

            assert mock_invoke.call_count == 3
            # Second call: resume attempt
            assert mock_invoke.call_args_list[1].kwargs.get('resume_session_id') == 'sess-123'
            # Third call: fresh fallback
            third_call = mock_invoke.call_args_list[2]
            assert 'resume_session_id' not in third_call.kwargs
            assert third_call.kwargs.get('prompt') == 'do stuff'
            assert got.success is True

    async def test_original_prompt_preserved_across_multiple_retries(self):
        """Multiple cap hits → fallback always uses original prompt, never mutated."""
        gate = make_gate_mock(
            account_count=3,
            before_invoke=AsyncMock(side_effect=['t-a', 't-b', 't-c']),
            # Two cap hits (with session), then success
            detect_cap_hit=MagicMock(side_effect=[True, True, False]),
            active_account_name='next',
        )

        r1 = _make_cap_result(session_id='sess-1')
        r2 = _make_cap_result(session_id='sess-2')
        r3 = _make_result()

        with (
            patch(
                'shared.cli_invoke.invoke_claude_agent',
                new_callable=AsyncMock,
                side_effect=[r1, r2, r3],
            ) as mock_invoke,
            patch('shared.cli_invoke.asyncio') as mock_asyncio,
        ):
            mock_asyncio.sleep = AsyncMock()
            await invoke_with_cap_retry(
                gate, 'test-label', prompt='original prompt here',
            )

            # First call: original prompt
            assert mock_invoke.call_args_list[0].kwargs.get('prompt') == 'original prompt here'
            # Second call: resume sess-1
            assert mock_invoke.call_args_list[1].kwargs.get('resume_session_id') == 'sess-1'
            assert mock_invoke.call_args_list[1].kwargs.get('prompt') == CAP_HIT_RESUME_PROMPT
            # Third call: resume sess-2
            assert mock_invoke.call_args_list[2].kwargs.get('resume_session_id') == 'sess-2'
            assert mock_invoke.call_args_list[2].kwargs.get('prompt') == CAP_HIT_RESUME_PROMPT

    async def test_fresh_fallback_regenerates_session_id(self):
        """Rejected resume → fresh fallback hands the CLI a NEW pre-allocated UUID.

        Regression for reify-3604: the resume attempt may already have committed
        the caller's pre-allocated UUID to disk, so reusing it on the fresh
        ``--session-id`` retry makes the CLI exit instantly with 'Session ID …
        is already in use'.  The fallback must drop resume_session_id and
        regenerate session_id.
        """
        gate = make_gate_mock(
            account_count=1,
            before_invoke=AsyncMock(side_effect=['token-a', 'token-a']),
            detect_cap_hit=MagicMock(return_value=False),
            active_account_name='acct',
        )

        failed_resume = measured_resume_rejection('sess-orig')
        ok_result = _make_result()

        with (
            patch(
                'shared.cli_invoke.invoke_claude_agent',
                new_callable=AsyncMock,
                side_effect=[failed_resume, ok_result],
            ) as mock_invoke,
            patch('shared.cli_invoke.asyncio') as mock_asyncio,
        ):
            mock_asyncio.sleep = AsyncMock()
            await invoke_with_cap_retry(
                gate, 'test-label',
                prompt='do stuff',
                session_id='sess-orig',
                resume_session_id='sess-orig',
            )

        assert mock_invoke.call_count == 2
        # First call: resume attempt with the caller's session id.
        assert mock_invoke.call_args_list[0].kwargs.get('resume_session_id') == 'sess-orig'
        # Second call: fresh fallback — resume dropped, session_id regenerated.
        second_call = mock_invoke.call_args_list[1]
        assert 'resume_session_id' not in second_call.kwargs
        new_sid = second_call.kwargs.get('session_id')
        assert new_sid and new_sid != 'sess-orig'
        assert str(uuid.UUID(new_sid)) == new_sid


@pytest.mark.asyncio
class TestResumeFallbackCounter:
    """``AgentResult.resume_fallbacks`` counts armed-then-rejected resumes.

    The population this makes visible: ``invoke_with_cap_retry`` armed
    ``--resume``, the CLI rejected the session before any model turn, and the
    loop retried fresh.  Without the count nothing records that a resume — and
    with it the whole prior transcript — was lost.  ``shared`` has no event store, so the count
    rides out on the result as the carrier the orchestrator reads (step-22)
    without ``shared`` acquiring an event-store dependency.

    THE PREDICATE, EXACTLY: every resumed attempt this loop made that the CLI
    then rejected (``is_resume_rejected``) — the caller's ``resume_session_id``
    AND any resume the loop re-armed itself off a capped attempt.  It is therefore not the answer to
    "did the resume the ORCHESTRATOR adopted survive?"; the orchestrator gates
    its ``session_resume_failed(stage='cli')`` emit on its own armed session id
    for that.  ``resume_fallback_session_ids`` names which sessions were lost,
    because after ``_reset_for_fresh_retry`` the ids are otherwise unrecoverable.

    THE LOAD-BEARING SUBTLETY: the retry loop rebinds ``result`` on every pass,
    so a counter stamped onto the DISCARDED first result is lost by
    construction.  Only a loop-local counter stamped at the single return point
    survives — which is exactly what the ``got is ok_result`` assertions below
    pin: the object handed back is the LAST result, not the failed one.
    """

    async def test_single_resume_fallback_counted(self):
        """One armed-then-rejected resume → the RETURNED result carries 1.

        Caller-initiated resume (the pooled-warm-lane shape): the first
        invocation carries the caller's ``resume_session_id``, the CLI rejects
        it, and the loop retries fresh and succeeds.
        """
        gate = make_gate_mock(
            account_count=1,
            before_invoke=AsyncMock(side_effect=['token-a', 'token-a']),
            detect_cap_hit=MagicMock(return_value=False),
            active_account_name='acct',
        )
        failed_resume = measured_resume_rejection('sess-lost')
        ok_result = _make_result()

        with (
            patch(
                'shared.cli_invoke.invoke_claude_agent',
                new_callable=AsyncMock,
                side_effect=[failed_resume, ok_result],
            ) as mock_invoke,
            patch('shared.cli_invoke.asyncio.sleep', new_callable=AsyncMock),
        ):
            got = await invoke_with_cap_retry(
                gate, 'test-label',
                prompt='do stuff',
                resume_session_id='sess-lost',
            )

        assert mock_invoke.call_count == 2
        assert got is ok_result, (
            'the loop rebinds result on each pass — the counter must be stamped '
            'on the final returned object, not on the discarded failed resume'
        )
        assert got.resume_fallbacks == 1
        assert got.resume_fallback_session_ids == ('sess-lost',)

    async def test_two_resume_fallbacks_counted(self):
        """Two armed-then-rejected resumes across a cap re-arm → the count reaches 2.

        Realistic FOUR-call shape: caller resume rejected (fallback 1) → fresh
        retry hits a cap that carries a session id → the loop re-arms
        ``--resume`` itself → that resume is rejected too (fallback 2) → fresh
        retry succeeds.  Proves the counter accumulates rather than latching at one.

        Also the row that pins the counter's REAL predicate: increment 2 comes
        from a resume the LOOP re-armed, not one the caller asked for — which
        is why the orchestrator's ``stage='cli'`` emit gates on its own armed
        session id instead of on a non-zero count.
        """
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=['t-a', 't-b', 't-a', 't-b']),
            detect_cap_hit=MagicMock(side_effect=[False, True, False, False]),
            active_account_name='acct-b',
        )
        failed_resume_1 = measured_resume_rejection('sess-lost')
        capped = _make_cap_result(session_id='sess-capped')
        failed_resume_2 = measured_resume_rejection('sess-capped')
        ok_result = _make_result()

        with (
            patch(
                'shared.cli_invoke.invoke_claude_agent',
                new_callable=AsyncMock,
                side_effect=[failed_resume_1, capped, failed_resume_2, ok_result],
            ) as mock_invoke,
            patch('shared.cli_invoke.asyncio.sleep', new_callable=AsyncMock),
        ):
            got = await invoke_with_cap_retry(
                gate, 'test-label',
                prompt='do stuff',
                resume_session_id='sess-lost',
            )

        assert mock_invoke.call_count == 4
        # Call 1 armed the caller's resume; call 3 armed the cap-hit re-resume.
        assert mock_invoke.call_args_list[0].kwargs.get('resume_session_id') == 'sess-lost'
        assert mock_invoke.call_args_list[2].kwargs.get('resume_session_id') == 'sess-capped'
        assert got is ok_result
        assert got.resume_fallbacks == 2
        # …and the carrier NAMES both lost sessions, oldest first.  The count
        # alone cannot: _reset_for_fresh_retry regenerates the pre-allocated
        # session_id and the cap re-arm replaced the armed id, so neither the
        # caller's id nor got.session_id identifies what was dropped.
        assert got.resume_fallback_session_ids == ('sess-lost', 'sess-capped')

    async def test_no_resume_leaves_counter_zero(self):
        """A plain invocation with no ``--resume`` leaves the default 0.

        Every existing caller must see an unchanged result shape: the field is
        additive, and a non-resumed invocation can never have lost a resume.

        Asserting ``== 0`` alone would pin the dataclass DEFAULT and stay green
        with the whole feature deleted, so the row asserts the behaviour that
        can actually break: exactly ONE call, carrying no ``resume_session_id``
        — i.e. the loop never armed (and so never lost) a resume of its own.
        """
        gate = make_gate_mock(detect_cap_hit=MagicMock(return_value=False))
        ok_result = _make_result()

        with patch(
            'shared.cli_invoke.invoke_claude_agent',
            new_callable=AsyncMock,
            return_value=ok_result,
        ) as mock_invoke:
            got = await invoke_with_cap_retry(gate, 'test-label', prompt='do stuff')

        assert got is ok_result
        assert mock_invoke.call_count == 1, 'no fresh retry should have happened'
        assert not mock_invoke.call_args_list[0].kwargs.get('resume_session_id')
        assert got.resume_fallbacks == 0
        assert got.resume_fallback_session_ids == ()

    async def test_successful_resume_reports_zero(self):
        """Scope check: the counter counts FALLBACKS taken, not resumes armed.

        A resumed invocation that SUCCEEDS took no fallback, so nothing was
        lost and the count stays 0 — the orchestrator must not emit a
        ``session_resume_failed`` event for a resume that worked.

        Same teeth as the row above: the resume is provably ARMED (call 1
        carries ``resume_session_id``) and provably NOT retried
        (``call_count == 1``), so a spurious increment or a lost stamp is
        detectable rather than masked by the field's default.
        """
        gate = make_gate_mock(detect_cap_hit=MagicMock(return_value=False))
        ok_result = _make_result()

        with patch(
            'shared.cli_invoke.invoke_claude_agent',
            new_callable=AsyncMock,
            return_value=ok_result,
        ) as mock_invoke:
            got = await invoke_with_cap_retry(
                gate, 'test-label', prompt='do stuff', resume_session_id='sess-ok',
            )

        assert got is ok_result
        assert mock_invoke.call_count == 1, (
            'the resume succeeded — no fresh fallback invocation should exist'
        )
        assert mock_invoke.call_args_list[0].kwargs.get('resume_session_id') == 'sess-ok'
        assert got.resume_fallbacks == 0
        assert got.resume_fallback_session_ids == ()

@pytest.mark.asyncio
class TestResumeDiscardProgressTimeout:
    """Regression for reify-4827 (task 2360 fix #2): a RESUMED invocation that
    hit the working-regime ceiling but made real agentic progress
    (transcript_turns > 0) must be RETURNED to the caller, not silently
    discarded into a fresh re-dispatch that restarts from the original
    prompt and throws away the transcript. The workflow gamma branch
    (``is_timed_out_with_progress``) owns re-resuming this session with its
    own continuation prompt.
    """

    async def test_resumed_progress_timeout_is_returned_not_reset(self):
        """Resumed invocation timed out WITH progress → returned verbatim.

        Only ONE invocation should occur: if the result were discarded into
        the generic non-cap-hit resume-failure branch, a second (fresh)
        invocation would fire and the caller would get back the fresh
        result instead — losing timed_out/transcript_turns entirely.
        """
        gate = make_gate_mock(
            account_count=1,
            before_invoke=AsyncMock(side_effect=['token-a', 'token-a']),
            detect_cap_hit=MagicMock(return_value=False),
            active_account_name='acct',
        )

        progress_timeout = _make_result(
            success=False, output='', timed_out=True, transcript_turns=7,
            session_id='sess-123',
        )
        ok_result = _make_result()

        with (
            patch(
                'shared.cli_invoke.invoke_claude_agent',
                new_callable=AsyncMock,
                side_effect=[progress_timeout, ok_result],
            ) as mock_invoke,
            patch('shared.cli_invoke.asyncio') as mock_asyncio,
        ):
            mock_asyncio.sleep = AsyncMock()
            got = await invoke_with_cap_retry(
                gate, 'test-label',
                prompt='do stuff',
                resume_session_id='sess-orig',
            )

        assert mock_invoke.call_count == 1
        assert got.success is False
        assert got.timed_out is True
        assert got.transcript_turns == 7

    async def test_resumed_zero_output_timeout_still_resets_fresh(self):
        """Regression guard: a resumed ZERO-output timeout (transcript_turns
        == 0) is NOT a progress timeout — it is mutually exclusive with
        ``is_timed_out_with_progress`` and must still take the existing
        fresh-fallback/wedge-clear path (unaffected by the new guard).
        """
        gate = make_gate_mock(
            account_count=1,
            before_invoke=AsyncMock(side_effect=['token-a', 'token-a']),
            detect_cap_hit=MagicMock(return_value=False),
            active_account_name='acct',
        )

        zero_output_timeout = _make_result(
            success=False, output='', timed_out=True, transcript_turns=0,
            session_id='sess-123',
        )
        ok_result = _make_result()

        with (
            patch(
                'shared.cli_invoke.invoke_claude_agent',
                new_callable=AsyncMock,
                side_effect=[zero_output_timeout, ok_result],
            ) as mock_invoke,
            patch('shared.cli_invoke.asyncio') as mock_asyncio,
        ):
            mock_asyncio.sleep = AsyncMock()
            got = await invoke_with_cap_retry(
                gate, 'test-label',
                prompt='real prompt',
                resume_session_id='sess-orig',
            )

        assert mock_invoke.call_count == 2
        second_call = mock_invoke.call_args_list[1]
        assert 'resume_session_id' not in second_call.kwargs
        assert second_call.kwargs.get('prompt') == 'real prompt'
        assert got.success is True


# ── Caller-initiated resume (crash recovery) ───────────────────────────


@pytest.mark.asyncio
class TestCallerInitiatedResume:
    """Regression for crash-recovery prompt-loss at workflow ↔ cli_invoke boundary.

    When the orchestrator resumes a crashed agent, it now passes the real task
    prompt + resume_session_id to invoke_with_cap_retry.  cli_invoke must
    substitute CRASH_RECOVERY_RESUME_PROMPT for the first subprocess call and
    restore the real task prompt on the fresh fallback after a rejected resume.
    """

    async def test_caller_resume_substitutes_continuation_prompt_and_restores_real_prompt_on_fresh_fallback(self):
        """cli_invoke swaps in CRASH_RECOVERY_RESUME_PROMPT then restores real prompt on fallback."""
        from shared.cli_invoke import CRASH_RECOVERY_RESUME_PROMPT

        gate = make_gate_mock(
            account_count=1,
            before_invoke=AsyncMock(side_effect=['tok-1', 'tok-2']),
            detect_cap_hit=MagicMock(return_value=False),
            active_account_name='acct',
        )

        failed_resume = measured_resume_rejection('sess-xyz')
        ok_result = _make_result()

        with patch(
            'shared.cli_invoke.invoke_claude_agent',
            new_callable=AsyncMock,
            side_effect=[failed_resume, ok_result],
        ) as mock_invoke:
            got = await invoke_with_cap_retry(
                gate, 'test-label',
                prompt='real task prompt',
                resume_session_id='sess-xyz',
            )

        assert got.success is True
        assert mock_invoke.call_count == 2

        # First call: resume attempt — cli_invoke must substitute the continuation prompt
        first_call = mock_invoke.call_args_list[0]
        assert first_call.kwargs.get('prompt') == CRASH_RECOVERY_RESUME_PROMPT
        assert first_call.kwargs.get('resume_session_id') == 'sess-xyz'

        # Second call: fresh fallback — real task prompt restored, no resume_session_id
        second_call = mock_invoke.call_args_list[1]
        assert 'resume_session_id' not in second_call.kwargs
        assert second_call.kwargs.get('prompt') == 'real task prompt'


# ── parse_claude_output timed_out propagation ───────────────────────────────

class TestParseClaudeOutputPropagatesTimedOut:
    """Parser always sets timed_out — callers no longer need to patch it post-hoc."""

    @pytest.mark.parametrize('input_timed_out', [True, False])
    @pytest.mark.parametrize(
        'stdout,stderr,returncode',
        [
            ('', 'timeout stderr', 1),
            ('not valid json', '', 1),
            (CLAUDE_VALID_JSON_STDOUT, '', 0),
        ],
        ids=['empty_stdout', 'json_decode_error', 'normal_parse'],
    )
    def test_propagates_timed_out(self, stdout, stderr, returncode, input_timed_out):
        """parse_claude_output propagates timed_out from the subprocess result."""
        sub = SubprocessResult(stdout=stdout, stderr=stderr, returncode=returncode,
                                duration_ms=100, timed_out=input_timed_out)
        agent = parse_claude_output(sub)
        assert agent.timed_out is input_timed_out

    def test_empty_output_preserves_duration_ms(self):
        """A subprocess that produced no stdout (e.g. SIGTERM'd on timeout)
        must forward its real duration to AgentResult so downstream heuristics
        can distinguish a true zero-cost instant exit from a long timeout.
        """
        sub = SubprocessResult(
            stdout='', stderr='terminated', returncode=-15,
            duration_ms=240_003, timed_out=True,
        )
        agent = parse_claude_output(sub)
        assert agent.subtype == 'error_empty_output'
        assert agent.timed_out is True
        assert agent.duration_ms == 240_003


class TestParseClaudeOutputDistinctTimeoutSubtype:
    """Task 2360 fix #3: the empty-stdout branch must distinguish a
    PRODUCTIVE timeout (transcript_turns>0 — the wall killed real work) from
    a genuine pre-turn wedge (transcript_turns==0/None) via ``subtype``, so
    downstream telemetry/steward/dry_run consumers can tell them apart
    instead of a fabricated 'error_empty_output' hiding real progress
    (reify-4827).
    """

    def test_timed_out_with_progress_gets_distinct_subtype(self):
        """timed_out=True + transcript_turns>0 → error_timeout_killed_with_progress."""
        sub = SubprocessResult(
            stdout='', stderr='terminated', returncode=-15,
            duration_ms=1_200_000, timed_out=True, transcript_turns=13,
        )
        agent = parse_claude_output(sub)
        assert agent.subtype == 'error_timeout_killed_with_progress'
        assert agent.success is False
        assert agent.timed_out is True
        assert agent.transcript_turns == 13

    def test_timed_out_zero_turns_keeps_empty_output_subtype(self):
        """timed_out=True + transcript_turns==0 → stays error_empty_output (wedge)."""
        sub = SubprocessResult(
            stdout='', stderr='terminated', returncode=-15,
            duration_ms=300_000, timed_out=True, transcript_turns=0,
        )
        agent = parse_claude_output(sub)
        assert agent.subtype == 'error_empty_output'
        assert agent.success is False
        assert agent.timed_out is True
        assert agent.transcript_turns == 0

    def test_timed_out_none_turns_keeps_empty_output_subtype(self):
        """timed_out=True + transcript_turns=None (unreadable) → stays error_empty_output."""
        sub = SubprocessResult(
            stdout='', stderr='terminated', returncode=-15,
            duration_ms=300_000, timed_out=True, transcript_turns=None,
        )
        agent = parse_claude_output(sub)
        assert agent.subtype == 'error_empty_output'
        assert agent.success is False
        assert agent.timed_out is True
        assert agent.transcript_turns is None

    def test_not_timed_out_stays_empty_output_regardless_of_turns(self):
        """timed_out=False (no kill) → always error_empty_output, even with a
        stray positive transcript_turns reading — the distinct subtype is
        reserved for an actual wall-clock TIMEOUT kill, not any progress
        reading in isolation.
        """
        sub = SubprocessResult(
            stdout='', stderr='', returncode=1,
            duration_ms=100, timed_out=False, transcript_turns=5,
        )
        agent = parse_claude_output(sub)
        assert agent.subtype == 'error_empty_output'
        assert agent.success is False


# ── transcript_turns field + propagation ─────────────────────────────────────


class TestTranscriptTurnsFieldAndPropagation:
    """Tests for transcript_turns field on SubprocessResult + AgentResult,
    and propagation through parse_claude_output on all three return paths.

    transcript_turns defaults to None and is propagated from the subprocess
    result to the AgentResult on every code path in parse_claude_output.
    """

    def test_subprocess_result_defaults_transcript_turns_none(self):
        """SubprocessResult.transcript_turns defaults to None."""
        r = SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=10)
        assert r.transcript_turns is None

    def test_agent_result_defaults_transcript_turns_none(self):
        """AgentResult.transcript_turns defaults to None."""
        r = AgentResult(success=True, output='ok')
        assert r.transcript_turns is None

    def test_propagation_empty_stdout_path(self):
        """Empty stdout path: SubprocessResult(transcript_turns=7) → AgentResult.transcript_turns==7.

        subtype is 'error_timeout_killed_with_progress' (not
        'error_empty_output') because timed_out=True with transcript_turns=7
        is a productive run killed at the wall, not a wedge (task 2360 fix
        #3) — see TestParseClaudeOutputDistinctTimeoutSubtype for the
        dedicated coverage of this branch.
        """
        sub = SubprocessResult(
            stdout='', stderr='', returncode=1,
            duration_ms=100, timed_out=True, transcript_turns=7,
        )
        agent = parse_claude_output(sub)
        assert agent.subtype == 'error_timeout_killed_with_progress'
        assert agent.transcript_turns == 7

    def test_propagation_json_decode_error_path(self):
        """JSON decode error path: transcript_turns=4 → AgentResult.transcript_turns==4."""
        sub = SubprocessResult(
            stdout='not json at all', stderr='', returncode=1,
            duration_ms=100, timed_out=True, transcript_turns=4,
        )
        agent = parse_claude_output(sub)
        assert agent.subtype == 'text_output'
        assert agent.transcript_turns == 4

    def test_propagation_valid_json_path(self):
        """Valid JSON parsed path: transcript_turns=2 → AgentResult.transcript_turns==2."""
        sub = SubprocessResult(
            stdout=CLAUDE_VALID_JSON_STDOUT, stderr='', returncode=0,
            duration_ms=100, transcript_turns=2,
        )
        agent = parse_claude_output(sub)
        assert agent.transcript_turns == 2

    def test_propagation_default_none(self):
        """Default (transcript_turns not set) → AgentResult.transcript_turns is None."""
        sub = SubprocessResult(
            stdout='', stderr='', returncode=1, duration_ms=100,
        )
        agent = parse_claude_output(sub)
        assert agent.transcript_turns is None


# ── schema salvage (R1) ────────────────────────────────────────────────────────


class TestParseClaudeOutputSchemaSalvage:
    """When the CLI reports is_error=True but a structured_output dict is
    attached, the parser salvages it: success=True and schema_salvaged=True.

    This covers the error_max_turns + valid --json-schema payload case that
    previously blocked the curator's drop/combine decisions (see task #1922
    investigation notes in plans/floating-snuggling-pebble.md).
    """

    def test_is_error_with_structured_output_is_salvaged(self):
        stdout = json.dumps({
            'subtype': 'error_max_turns',
            'is_error': True,
            'cost_usd': 0.01,
            'duration_ms': 500,
            'num_turns': 2,
            'session_id': 'sess-x',
            'structured_output': {'action': 'drop', 'justification': 'dup'},
            'result': 'boom',
        })
        sub = SubprocessResult(stdout=stdout, stderr='', returncode=1,
                                duration_ms=500, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.success is True
        assert agent.schema_salvaged is True
        assert agent.structured_output == {
            'action': 'drop', 'justification': 'dup',
        }
        # Raw error text preserved for diagnostics
        assert agent.output == 'boom'

    def test_is_error_without_structured_output_not_salvaged(self):
        stdout = json.dumps({
            'subtype': 'error_max_turns',
            'is_error': True,
            'cost_usd': 0.0,
            'duration_ms': 100,
            'num_turns': 1,
            'result': 'just an error',
        })
        sub = SubprocessResult(stdout=stdout, stderr='', returncode=1,
                                duration_ms=100, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.success is False
        assert agent.schema_salvaged is False

    def test_clean_success_sets_schema_salvaged_false(self):
        stdout = CLAUDE_VALID_JSON_STDOUT
        sub = SubprocessResult(stdout=stdout, stderr='', returncode=0,
                                duration_ms=100, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.success is True
        assert agent.schema_salvaged is False

    def test_is_error_with_non_dict_structured_output_not_salvaged(self):
        # structured_output is a string, not a dict — no salvage.
        stdout = json.dumps({
            'subtype': 'error_max_turns',
            'is_error': True,
            'cost_usd': 0.0,
            'duration_ms': 100,
            'num_turns': 1,
            'structured_output': 'not-a-dict',
            'result': 'err',
        })
        sub = SubprocessResult(stdout=stdout, stderr='', returncode=1,
                                duration_ms=100, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.success is False
        assert agent.schema_salvaged is False


# ── api_error_status surfacing ────────────────────────────────────────────────


class TestAgentResultApiErrorStatusField:
    """AgentResult surfaces HTTP error status for auth/permission failures."""

    def test_api_error_status_defaults_none(self):
        """AgentResult.api_error_status defaults to None when not set."""
        result = AgentResult(success=True, output='ok')
        assert result.api_error_status is None

    def test_api_error_status_accepts_int(self):
        """api_error_status can be set to an HTTP status code."""
        result = AgentResult(success=False, output='forbidden', api_error_status=403)
        assert result.api_error_status == 403


class TestParseClaudeOutputApiErrorStatus:
    """parse_claude_output populates api_error_status when present in CLI JSON."""

    def test_populated_when_present(self):
        """api_error_status passes through from CLI JSON."""
        stdout = json.dumps({
            'subtype': 'error',
            'is_error': True,
            'cost_usd': 0.0,
            'duration_ms': 100,
            'num_turns': 0,
            'api_error_status': 403,
            'result': 'Your organization does not have access to Claude',
        })
        sub = SubprocessResult(stdout=stdout, stderr='', returncode=1,
                                duration_ms=100, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.api_error_status == 403
        assert agent.success is False

    def test_none_when_absent(self):
        """api_error_status is None when CLI JSON omits the field."""
        sub = SubprocessResult(stdout=CLAUDE_VALID_JSON_STDOUT, stderr='',
                                returncode=0, duration_ms=100, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.api_error_status is None

    def test_none_on_empty_output(self):
        """api_error_status is None for the empty-output early return."""
        sub = SubprocessResult(stdout='', stderr='', returncode=1,
                                duration_ms=10, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.api_error_status is None

    def test_none_on_json_decode_error(self):
        """api_error_status is None for the text-output fallback path."""
        sub = SubprocessResult(stdout='not json', stderr='', returncode=0,
                                duration_ms=10, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.api_error_status is None


@pytest.mark.asyncio
class TestInvokeWithCapRetryOutcomeRouting:
    """Pin invoke_with_cap_retry's caller-visible routing of a local CLI
    error, an unresolvable resume, an auth failure and a zero-output wedge
    (task beta consumer-rewire, reify-3604 at the cli layer).

    That routing is derived from one ``classify_invocation`` per attempt;
    test_cap_retry_attempt_verdict.py (B6) pins that single classification on
    a real gate, so these tests assert routing only.
    """

    async def test_reify_3604_cli_local_error_not_treated_as_cap(self):
        """A zero-cost, <=1-turn, sub-5s failure whose stderr carries a
        NON_CAP_CLI_ERROR_MARKER classifies as CliLocalError and must NOT be
        treated as a cap hit: single invocation, no _handle_cap_detected
        call, no sleep, failed result returned verbatim.
        """
        gate = make_gate_mock(detect_cap_hit=MagicMock(return_value=False))
        gate._handle_cap_detected = MagicMock(return_value=True)
        result = _make_result(
            success=False, cost_usd=0, turns=0, duration_ms=300,
            stderr='Error: is already in use foo bar',
        )
        with (
            patch('shared.cli_invoke.invoke_claude_agent', new_callable=AsyncMock,
                  return_value=result) as mock_invoke,
            patch('shared.cli_invoke.asyncio.sleep', new_callable=AsyncMock) as mock_sleep,
        ):
            got = await invoke_with_cap_retry(gate, 'lbl', prompt='hi')

        mock_invoke.assert_awaited_once()
        gate._handle_cap_detected.assert_not_called()
        mock_sleep.assert_not_awaited()
        assert got is result
        assert got.success is False

    async def test_unresolvable_resume_session_not_treated_as_cap(self):
        """An unresolvable ``--resume`` must not mark a HEALTHY account CAPPED.

        Exactly the reify-3604 shape, third instance (after the ``ServerError``
        escape of 2026-07-29): a zero-cost, <=1-turn, sub-5s failure the CLI
        produced entirely LOCALLY — it resolves the session id against the
        on-disk transcript store and exits before contacting the API, so a usage
        cap can never be the cause.  Before S20 η the zero-cost heuristic net
        reported such a failure as a SYNTHETIC cap hit, churning the account pool
        through compounding cooldowns for an error the API never saw.

        A genuine rejection exits in about 1s, inside the old net's 5000 ms window
        (re-measured on CLI 2.1.314, task 5579).  The stderr string and its
        placement were first measured against Claude Code CLI 2.1.236 on
        2026-08-19.
        """
        gate = make_gate_mock(detect_cap_hit=MagicMock(return_value=False))
        gate._handle_cap_detected = MagicMock(return_value=True)
        result = _make_result(
            success=False, cost_usd=0, turns=1, duration_ms=400,
            stderr=(
                'No conversation found with session ID: '
                '4aed993b-20c0-4b91-a8dd-60180e7db2e0'
            ),
        )
        with (
            patch('shared.cli_invoke.invoke_claude_agent', new_callable=AsyncMock,
                  return_value=result) as mock_invoke,
            patch('shared.cli_invoke.asyncio.sleep', new_callable=AsyncMock) as mock_sleep,
        ):
            got = await invoke_with_cap_retry(gate, 'lbl', prompt='hi')

        mock_invoke.assert_awaited_once()
        gate._handle_cap_detected.assert_not_called()
        mock_sleep.assert_not_awaited()
        assert got is result

    async def test_auth_failure_401_403_routes_via_outcome(self):
        """A 401/403 result routes to _handle_auth_failure + failover,
        without sleeping (i.e. not counted as a cap hit).
        """
        gate = make_gate_mock(
            before_invoke=AsyncMock(side_effect=['tok-a', 'tok-b']),
            active_account_name='acct-a',
        )
        gate._handle_auth_failure = MagicMock(return_value=True)
        auth_failed = _make_result(
            success=False, output='Unauthorized', api_error_status=403,
            cost_usd=0.0,
        )
        ok = _make_result(success=True, cost_usd=0.5)
        with (
            patch('shared.cli_invoke.invoke_claude_agent', new_callable=AsyncMock,
                  side_effect=[auth_failed, ok]) as mock_invoke,
            patch('shared.cli_invoke.asyncio.sleep', new_callable=AsyncMock) as mock_sleep,
        ):
            got = await invoke_with_cap_retry(gate, 'lbl', prompt='hi')

        assert got.success is True
        assert mock_invoke.await_count == 2
        gate._handle_auth_failure.assert_called_once()
        mock_sleep.assert_not_awaited()

    async def test_zero_output_wedge_on_resume_clears_session(self):
        """A zero-output timed-out result on a caller-initiated resume clears
        the wedged resume_session_id and retries fresh with the original
        prompt.
        """
        gate = make_gate_mock(detect_cap_hit=MagicMock(return_value=False))
        wedge = AgentResult(
            success=False, output='', cost_usd=0.0,
            duration_ms=300_000, turns=0, session_id='wedged-Y',
            timed_out=True, transcript_turns=0,
        )
        ok = _make_result(success=True, cost_usd=0.5)
        with (
            patch('shared.cli_invoke.invoke_claude_agent', new_callable=AsyncMock,
                  side_effect=[wedge, ok]) as mock_invoke,
            patch('shared.cli_invoke.asyncio.sleep', new_callable=AsyncMock),
        ):
            got = await invoke_with_cap_retry(
                gate, 'lbl', prompt='real-prompt', resume_session_id='wedged-Y',
            )

        assert got.success is True
        assert mock_invoke.await_count == 2
        second = mock_invoke.call_args_list[1]
        assert second.kwargs.get('resume_session_id') is None
        assert second.kwargs.get('prompt') == 'real-prompt'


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


class TestBudgetExhaustedSubtype:
    """The CLI wire value every package compares a budget abort against."""

    def test_is_the_claude_cli_wire_value(self):
        assert BUDGET_EXHAUSTED_SUBTYPE == 'error_max_budget_usd'


class TestClassifyAgentFailureBudget:
    """A run ended by the CLI's own ``--max-budget-usd`` ceiling classifies
    BUDGET, ranked like MAX_TURNS: below the wall-clock rule, above every
    status heuristic, because a budget abort proves the API accepted the
    request and billed real tokens."""

    def test_kind_value_is_the_census_token(self):
        assert AgentFailureKind.BUDGET == 'budget'

    def test_budget_abort_classifies_budget(self):
        result = AgentResult(
            success=False, output='', subtype=BUDGET_EXHAUSTED_SUBTYPE,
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
            success=True, output='done', subtype=BUDGET_EXHAUSTED_SUBTYPE,
            turns=40, cost_usd=5.01,
        )
        assert classify_agent_failure(result).kind is AgentFailureKind.SUCCESS

    def test_timed_out_outranks_budget(self):
        result = AgentResult(
            success=False, output='', subtype=BUDGET_EXHAUSTED_SUBTYPE,
            timed_out=True, duration_ms=600_000, transcript_turns=0,
        )
        assert classify_agent_failure(result).kind is AgentFailureKind.TIMED_OUT

    def test_budget_outranks_404_model_not_found(self):
        result = AgentResult(
            success=False, output='', subtype=BUDGET_EXHAUSTED_SUBTYPE,
            cost_usd=1.0, api_error_status=404,
        )
        assert classify_agent_failure(result).kind is AgentFailureKind.BUDGET

    @pytest.mark.parametrize('status', [401, 429])
    def test_budget_outranks_non_5xx_api_error_status(self, status):
        result = AgentResult(
            success=False, output='', subtype=BUDGET_EXHAUSTED_SUBTYPE,
            cost_usd=1.0, api_error_status=status,
        )
        assert classify_agent_failure(result).kind is AgentFailureKind.BUDGET

    def test_agrees_with_classify_cap_kill(self):
        result = AgentResult(
            success=False, output='', subtype=BUDGET_EXHAUSTED_SUBTYPE, cost_usd=1.0,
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


# ---------------------------------------------------------------------------
# Periodic cap_wait log
# ---------------------------------------------------------------------------

_PERIODIC_SLEEP_PATCH = 'shared.cli_invoke.asyncio.sleep'
_PERIODIC_INVOKE_PATCH = 'shared.cli_invoke.invoke_claude_agent'


@pytest.mark.asyncio
class TestCapWaitPeriodicLog:
    """Periodic structured cap_wait JSON line emitted during exact-detect cap-hit waits.

    Verifies: JSON structure and keys, task_id field, soonest_open_at (from
    UsageGate.soonest_resets_at), and ~10-min throttling (600 s window).
    RED until step-8 adds the logging logic.
    """

    def _exact_hit_gate(self, hits: int, *, soonest_resets_at=None) -> MagicMock:
        """Gate mock: detect_cap_hit=True for *hits* calls, then False (success)."""
        gate = make_gate_mock(
            detect_cap_hit=MagicMock(side_effect=[True] * hits + [False]),
        )
        gate.soonest_resets_at = soonest_resets_at
        return gate

    async def test_cap_wait_json_line_emitted_on_first_hit(self, caplog):
        """First exact-detect cap hit emits a cap_wait JSON line at WARNING level."""
        gate = self._exact_hit_gate(hits=1)

        with (
            patch(_PERIODIC_INVOKE_PATCH, new_callable=AsyncMock, side_effect=[_make_cap_result()] + [_make_result()]),
            patch(_PERIODIC_SLEEP_PATCH, new_callable=AsyncMock),
            patch('shared.cli_invoke.time.monotonic', return_value=0.0),
            caplog.at_level(logging.WARNING, logger='shared.cli_invoke'),
        ):
            await invoke_with_cap_retry(gate, 'my-task', prompt='hi', cap_wait_sanity_secs=None)

        cap_wait_lines = [msg for msg in caplog.messages if '"event"' in msg and 'cap_wait' in msg]
        assert cap_wait_lines, f'Expected cap_wait log line; got messages: {caplog.messages}'
        data = json.loads(cap_wait_lines[0])
        assert data['event'] == 'cap_wait'
        assert 'label' in data
        assert 'elapsed_s' in data
        assert 'soonest_open_at' in data
        assert 'next_probe_in_s' in data

    async def test_cap_wait_label_matches_label_arg(self, caplog):
        """'label' in the cap_wait line equals the label argument to invoke_with_cap_retry."""
        gate = self._exact_hit_gate(hits=1)
        label = 'task-99-architect'

        with (
            patch(_PERIODIC_INVOKE_PATCH, new_callable=AsyncMock, side_effect=[_make_cap_result()] + [_make_result()]),
            patch(_PERIODIC_SLEEP_PATCH, new_callable=AsyncMock),
            patch('shared.cli_invoke.time.monotonic', return_value=0.0),
            caplog.at_level(logging.WARNING, logger='shared.cli_invoke'),
        ):
            await invoke_with_cap_retry(gate, label, prompt='hi', cap_wait_sanity_secs=None)

        lines = [msg for msg in caplog.messages if '"event"' in msg and 'cap_wait' in msg]
        assert lines
        assert json.loads(lines[0])['label'] == label

    async def test_cap_wait_soonest_open_at_is_iso_of_gate_resets_at(self, caplog):
        """soonest_open_at is the ISO-8601 string of gate.soonest_resets_at when known."""
        reset_dt = datetime(2025, 6, 1, 8, 0, 0, tzinfo=UTC)
        gate = self._exact_hit_gate(hits=1, soonest_resets_at=reset_dt)

        with (
            patch(_PERIODIC_INVOKE_PATCH, new_callable=AsyncMock, side_effect=[_make_cap_result()] + [_make_result()]),
            patch(_PERIODIC_SLEEP_PATCH, new_callable=AsyncMock),
            patch('shared.cli_invoke.time.monotonic', return_value=0.0),
            caplog.at_level(logging.WARNING, logger='shared.cli_invoke'),
        ):
            await invoke_with_cap_retry(gate, 'task-x', prompt='hi', cap_wait_sanity_secs=None)

        lines = [msg for msg in caplog.messages if '"event"' in msg and 'cap_wait' in msg]
        assert lines
        assert json.loads(lines[0])['soonest_open_at'] == reset_dt.isoformat()

    async def test_cap_wait_soonest_open_at_null_when_unknown(self, caplog):
        """soonest_open_at is null in the JSON when gate.soonest_resets_at is None."""
        gate = self._exact_hit_gate(hits=1, soonest_resets_at=None)

        with (
            patch(_PERIODIC_INVOKE_PATCH, new_callable=AsyncMock, side_effect=[_make_cap_result()] + [_make_result()]),
            patch(_PERIODIC_SLEEP_PATCH, new_callable=AsyncMock),
            patch('shared.cli_invoke.time.monotonic', return_value=0.0),
            caplog.at_level(logging.WARNING, logger='shared.cli_invoke'),
        ):
            await invoke_with_cap_retry(gate, 'task-x', prompt='hi', cap_wait_sanity_secs=None)

        lines = [msg for msg in caplog.messages if '"event"' in msg and 'cap_wait' in msg]
        assert lines
        assert json.loads(lines[0])['soonest_open_at'] is None

    async def test_cap_wait_throttled_single_log_within_600s(self, caplog):
        """Three consecutive cap hits within a <600 s window emit exactly ONE log line."""
        gate = self._exact_hit_gate(hits=3)

        with (
            patch(_PERIODIC_INVOKE_PATCH, new_callable=AsyncMock, side_effect=[_make_cap_result()] * 3 + [_make_result()]),
            patch(_PERIODIC_SLEEP_PATCH, new_callable=AsyncMock),
            # All monotonic calls return 0.0 — time never advances, throttle stays active
            patch('shared.cli_invoke.time.monotonic', return_value=0.0),
            caplog.at_level(logging.WARNING, logger='shared.cli_invoke'),
        ):
            await invoke_with_cap_retry(gate, 'task', prompt='hi', cap_wait_sanity_secs=None)

        lines = [msg for msg in caplog.messages if '"event"' in msg and 'cap_wait' in msg]
        assert len(lines) == 1, (
            f'Expected exactly 1 cap_wait log within 600 s window, got {len(lines)}: {lines}'
        )

    async def test_cap_wait_second_log_after_600s(self, caplog):
        """A second cap_wait log is emitted after >=600 s have elapsed since the first."""
        gate = self._exact_hit_gate(hits=3)

        # Monotonic sequence: one time.monotonic() call per cap-hit iteration
        #   call 1: retry_start = 0.0
        #   call 2: hit-1 now = 0.0   → log emitted (last=0.0)
        #   call 3: hit-2 now = 300.0 → 300−0=300 < 600 → throttled
        #   call 4: hit-3 now = 700.0 → 700−0=700 >= 600 → log emitted
        monotonic_vals = itertools.chain(
            [0.0, 0.0, 300.0, 700.0],
            itertools.repeat(700.0),
        )

        with (
            patch(_PERIODIC_INVOKE_PATCH, new_callable=AsyncMock, side_effect=[_make_cap_result()] * 3 + [_make_result()]),
            patch(_PERIODIC_SLEEP_PATCH, new_callable=AsyncMock),
            patch('shared.cli_invoke.time.monotonic', side_effect=monotonic_vals),
            caplog.at_level(logging.WARNING, logger='shared.cli_invoke'),
        ):
            await invoke_with_cap_retry(gate, 'task', prompt='hi', cap_wait_sanity_secs=None)

        lines = [msg for msg in caplog.messages if '"event"' in msg and 'cap_wait' in msg]
        assert len(lines) == 2, (
            f'Expected 2 cap_wait logs (first at t=0, second after t=700), '
            f'got {len(lines)}: {lines}'
        )


class TestSchemaToolDenied:
    """Detect the schema-tool-denied signature (CLI tool-exclusion semantics
    changed again): ``is_error`` with no structured payload and a
    ``StructuredOutput`` permission denial.  This is NOT salvaged to success —
    it sets ``schema_tool_denied`` so the curator can raise a loud escalation.
    """

    def _denied_result(self, denials):
        data = {
            'subtype': 'error_max_structured_output_retries',
            'is_error': True,
            'structured_output': None,
            'permission_denials': denials,
            'result': 'tool denied',
            'cost_usd': 0.0,
            'num_turns': 4,
        }
        return make_subprocess_result(stdout=json.dumps(data), returncode=1)

    def test_structuredoutput_denial_sets_flag_not_salvaged(self):
        result = self._denied_result([
            {'tool_name': 'StructuredOutput',
             'tool_input': {'action': 'drop', 'justification': 'x'}},
        ])
        parsed = parse_claude_output(result)
        assert parsed.success is False  # explicitly NOT salvaged to success
        assert parsed.schema_tool_denied is True

    def test_non_schema_denial_does_not_set_flag(self):
        result = self._denied_result([
            {'tool_name': 'Bash', 'tool_input': {'command': 'ls'}},
        ])
        parsed = parse_claude_output(result)
        assert parsed.success is False
        assert parsed.schema_tool_denied is False


# ── parse_claude_output proc_tree propagation ────────────────────────────────


class TestParseClaudeOutputProcTree:
    """parse_claude_output propagates proc_tree from SubprocessResult onto AgentResult.

    Fails RED because neither SubprocessResult nor AgentResult has a proc_tree
    field yet.
    """

    @pytest.mark.parametrize('stdout,returncode', [
        ('', 1),
        ('not-json', 1),
        (CLAUDE_VALID_JSON_STDOUT, 0),
    ], ids=['empty_stdout', 'json_decode_error', 'normal_parse'])
    def test_proc_tree_propagated_on_all_parse_paths(self, stdout, returncode):
        """proc_tree is copied to AgentResult on every parse_claude_output return path."""
        tree = 'snapshot_process_group(55555): 1 process(es) in group:\n  pid=55555 ppid=1 state=S wchan=hrtimer_nanosleep comm=sleep\n'
        sub = SubprocessResult(
            stdout=stdout, stderr='', returncode=returncode,
            duration_ms=100, timed_out=True, proc_tree=tree,
        )
        agent = parse_claude_output(sub)
        assert agent.proc_tree == tree, (
            f'Expected proc_tree to be propagated, got: {agent.proc_tree!r}'
        )

    def test_proc_tree_defaults_empty_when_not_set(self):
        """proc_tree is empty string by default (no proc_tree on SubprocessResult)."""
        sub = SubprocessResult(stdout='', stderr='', returncode=1,
                                duration_ms=10, timed_out=False)
        agent = parse_claude_output(sub)
        assert agent.proc_tree == ''


class TestIsZeroOutputTimeout:
    """Unit tests for the is_zero_output_timeout() predicate.

    This predicate captures the fresh-invocation wedge condition first observed
    in reify-4429 (2026-06-11): the CLI subprocess hangs for the full
    invocation_timeout producing zero output.  The same three-field condition
    is used by the task-1532 resume-variant wedge guard
    (invoke_with_cap_retry:644-648).
    """

    def _zero_output_result(self) -> AgentResult:
        """Build a canonical zero-output timed-out AgentResult."""
        return AgentResult(
            success=False,
            output='Agent produced no output',
            timed_out=True,
            turns=0,
            cost_usd=0.0,
            duration_ms=1_200_000,
        )

    def test_true_for_canonical_zero_output_timeout(self):
        """timed_out=True, turns=0, cost_usd=0.0 → True."""
        result = self._zero_output_result()
        assert is_zero_output_timeout(result) is True

    def test_false_when_not_timed_out(self):
        """timed_out=False makes it a normal (non-wedged) result."""
        result = self._zero_output_result()
        result.timed_out = False
        assert is_zero_output_timeout(result) is False

    def test_false_when_turns_nonzero(self):
        """turns>0 means the CLI did real agentic work — not a zero-output wedge."""
        result = self._zero_output_result()
        result.turns = 1
        assert is_zero_output_timeout(result) is False

    def test_false_when_cost_nonzero(self):
        """cost_usd>0.0 means tokens were consumed — not a zero-output wedge."""
        result = self._zero_output_result()
        result.cost_usd = 0.01
        assert is_zero_output_timeout(result) is False

    def test_false_for_successful_result(self):
        """A successful result is definitionally not a zero-output wedge."""
        result = AgentResult(
            success=True,
            output='Done!',
            timed_out=False,
            turns=5,
            cost_usd=0.25,
        )
        assert is_zero_output_timeout(result) is False

    # ── transcript_turns-driven cases (task 1778) ─────────────────────────────

    def test_transcript_turns_zero_is_true(self):
        """timed_out=True, transcript_turns=0 → True (transcript says no work)."""
        result = AgentResult(
            success=False, output='', timed_out=True,
            turns=0, cost_usd=0.0, transcript_turns=0,
        )
        assert is_zero_output_timeout(result) is True

    def test_transcript_turns_nonzero_beats_legacy_zero_defaults(self):
        """timed_out=True, transcript_turns=5, turns=0, cost_usd=0.0 → False.

        transcript_turns authoritative: work was done even though legacy
        fields show zero (reify-4415 case: 43 assistant turns, 0 JSON output).
        """
        result = AgentResult(
            success=False, output='', timed_out=True,
            turns=0, cost_usd=0.0, transcript_turns=5,
        )
        assert is_zero_output_timeout(result) is False

    def test_transcript_turns_none_legacy_fallback_zero(self):
        """timed_out=True, transcript_turns=None, turns=0, cost_usd=0.0 → True (legacy fallback)."""
        result = AgentResult(
            success=False, output='', timed_out=True,
            turns=0, cost_usd=0.0, transcript_turns=None,
        )
        assert is_zero_output_timeout(result) is True

    def test_transcript_turns_none_legacy_fallback_nonzero_turns(self):
        """timed_out=True, transcript_turns=None, turns=3 → False (legacy: turns>0)."""
        result = AgentResult(
            success=False, output='', timed_out=True,
            turns=3, cost_usd=0.0, transcript_turns=None,
        )
        assert is_zero_output_timeout(result) is False

    def test_transcript_turns_none_legacy_fallback_nonzero_cost(self):
        """timed_out=True, transcript_turns=None, cost_usd=0.01 → False (legacy: cost>0)."""
        result = AgentResult(
            success=False, output='', timed_out=True,
            turns=0, cost_usd=0.01, transcript_turns=None,
        )
        assert is_zero_output_timeout(result) is False

    def test_not_timed_out_transcript_zero(self):
        """timed_out=False, transcript_turns=0 → False (not a timeout at all)."""
        result = AgentResult(
            success=True, output='done', timed_out=False,
            turns=0, cost_usd=0.0, transcript_turns=0,
        )
        assert is_zero_output_timeout(result) is False


class TestIsTimedOutWithProgress:
    """Tests for is_timed_out_with_progress() and mutual-exclusivity invariant.

    Mutual-exclusivity invariant: when timed_out=True and transcript_turns is
    not None, exactly one of {is_zero_output_timeout, is_timed_out_with_progress}
    is True.
    """

    def test_timed_out_with_nonzero_turns_is_true(self):
        """timed_out=True, transcript_turns=5 → True."""
        result = AgentResult(
            success=False, output='', timed_out=True, transcript_turns=5,
        )
        assert is_timed_out_with_progress(result) is True

    def test_timed_out_with_zero_turns_is_false(self):
        """timed_out=True, transcript_turns=0 → False (no progress)."""
        result = AgentResult(
            success=False, output='', timed_out=True, transcript_turns=0,
        )
        assert is_timed_out_with_progress(result) is False

    def test_timed_out_with_none_turns_is_false(self):
        """timed_out=True, transcript_turns=None → False (transcript unknown)."""
        result = AgentResult(
            success=False, output='', timed_out=True, transcript_turns=None,
        )
        assert is_timed_out_with_progress(result) is False

    def test_not_timed_out_with_nonzero_turns_is_false(self):
        """timed_out=False, transcript_turns=5 → False (not a timeout)."""
        result = AgentResult(
            success=True, output='done', timed_out=False, transcript_turns=5,
        )
        assert is_timed_out_with_progress(result) is False

    def test_mutual_exclusivity_zero_turns(self):
        """timed_out=True, transcript_turns=0: exactly zero_output=True, progress=False."""
        result = AgentResult(
            success=False, output='', timed_out=True, transcript_turns=0,
        )
        zero = is_zero_output_timeout(result)
        progress = is_timed_out_with_progress(result)
        assert zero is True and progress is False
        assert zero != progress  # mutually exclusive

    def test_mutual_exclusivity_nonzero_turns(self):
        """timed_out=True, transcript_turns=5: exactly zero_output=False, progress=True."""
        result = AgentResult(
            success=False, output='', timed_out=True, transcript_turns=5,
        )
        zero = is_zero_output_timeout(result)
        progress = is_timed_out_with_progress(result)
        assert zero is False and progress is True
        assert zero != progress  # mutually exclusive


class TestClaudeBinaryResolution:
    """Unit tests for claude_binary_spec() / resolve_claude_binary() in cli_invoke.

    These exist because of the 2026-08-13→08-18 outage: ``build_claude_argv``
    emitted the bare PATH name ``claude`` as argv[0], the fused-memory systemd
    unit pinned no ``Environment=PATH=``, and the inherited user-manager PATH
    lacked ``~/.local/bin`` — so every curator LLM call raised
    ``FileNotFoundError`` for 80+ hours with no diagnostic naming the binary.
    """

    def test_spec_defaults_to_bare_claude_when_env_unset(self, monkeypatch):
        """CLAUDE_BINARY unset → the historical bare name 'claude'."""
        from shared.cli_invoke import claude_binary_spec
        monkeypatch.delenv('CLAUDE_BINARY', raising=False)
        assert claude_binary_spec() == 'claude'

    def test_spec_returns_env_override(self, monkeypatch):
        """CLAUDE_BINARY set → that value verbatim (the operator escape hatch)."""
        from shared.cli_invoke import claude_binary_spec
        monkeypatch.setenv('CLAUDE_BINARY', '/opt/claude/bin/claude')
        assert claude_binary_spec() == '/opt/claude/bin/claude'

    def test_spec_ignores_empty_env_value(self, monkeypatch):
        """CLAUDE_BINARY='' is treated as unset, not as an empty argv[0]."""
        from shared.cli_invoke import claude_binary_spec
        monkeypatch.setenv('CLAUDE_BINARY', '')
        assert claude_binary_spec() == 'claude'

    def test_resolve_returns_absolute_path_for_real_executable(self, monkeypatch, tmp_path):
        """CLAUDE_BINARY pointing at an executable file → its absolute path."""
        from shared.cli_invoke import resolve_claude_binary
        exec_file = tmp_path / 'claude'
        exec_file.write_text('#!/bin/sh\nexit 0\n')
        exec_file.chmod(0o755)
        monkeypatch.setenv('CLAUDE_BINARY', str(exec_file))
        assert resolve_claude_binary() == str(exec_file)

    def test_resolve_returns_none_for_missing_path_without_raising(self, monkeypatch, tmp_path):
        """An unresolvable spec yields None — never an exception.

        Every spawn path (and several test suites that never run the CLI)
        reaches this helper, so raising here would break callers that only
        wanted to assemble an argv.
        """
        from shared.cli_invoke import resolve_claude_binary
        monkeypatch.setenv('CLAUDE_BINARY', str(tmp_path / 'no-such-claude'))
        assert resolve_claude_binary() is None


# ── Transcript readers ────────────────────────────────────────────────────────


class TestCountTranscriptTurns:
    """Unit tests for count_transcript_turns(config_dir, session_id).

    The function reads a JSONL transcript file named <session_id>.jsonl under
    <config_dir>/projects/*/ and counts records with type=='assistant'.
    It is tolerant: truncated/unparseable lines are skipped (not None).
    None is returned only when the file cannot be located or the whole read
    raises catastrophically.
    """

    def _write_transcript(self, base: Path, session_id: str, lines: list[str]) -> Path:
        """Write a JSONL transcript under base/projects/<slug>/<session_id>.jsonl."""
        slug_dir = base / 'projects' / 'myproject'
        slug_dir.mkdir(parents=True, exist_ok=True)
        transcript = slug_dir / f'{session_id}.jsonl'
        transcript.write_text('\n'.join(lines) + '\n')
        return transcript

    def test_counts_assistant_records(self, tmp_path):
        """3 assistant records interleaved with user/system → returns 3."""
        sid = 'session-abc-001'
        lines = [
            json.dumps({'type': 'system', 'content': 'hello'}),
            json.dumps({'type': 'assistant', 'content': 'turn 1'}),
            json.dumps({'type': 'user', 'content': 'prompt 2'}),
            json.dumps({'type': 'assistant', 'content': 'turn 2'}),
            json.dumps({'type': 'user', 'content': 'prompt 3'}),
            json.dumps({'type': 'assistant', 'content': 'turn 3'}),
        ]
        self._write_transcript(tmp_path, sid, lines)
        result = count_transcript_turns(
            config_dir=tmp_path, session_id=sid
        )
        assert result == 3

    def test_truncated_final_line_skipped_tolerantly(self, tmp_path):
        """2 complete assistant records + truncated final line → returns 2 (not None)."""
        sid = 'session-abc-002'
        lines = [
            json.dumps({'type': 'assistant', 'content': 'turn 1'}),
            json.dumps({'type': 'user', 'content': 'prompt'}),
            json.dumps({'type': 'assistant', 'content': 'turn 2'}),
            '{"type": "assistant", "content": "trunc',  # truncated / unparseable
        ]
        self._write_transcript(tmp_path, sid, lines)
        result = count_transcript_turns(
            config_dir=tmp_path, session_id=sid
        )
        assert result == 2

    def test_absent_session_returns_none(self, tmp_path):
        """No matching transcript file for the session id → None."""
        sid = 'session-does-not-exist'
        # Create projects dir but no matching file
        (tmp_path / 'projects' / 'myproject').mkdir(parents=True, exist_ok=True)
        result = count_transcript_turns(
            config_dir=tmp_path, session_id=sid
        )
        assert result is None


class TestReadTranscriptRecords:
    """Unit tests for read_transcript_records(config_dir, session_id).

    The function reads a JSONL transcript file and returns ALL parsed records as
    a list of dicts, preserving order.  Tolerant: unparseable lines are skipped,
    not None.  None is returned only when the file cannot be located or the
    whole read raises.
    """

    def _write_transcript(self, base: Path, session_id: str, lines: list[str]) -> Path:
        slug_dir = base / 'projects' / 'myproject'
        slug_dir.mkdir(parents=True, exist_ok=True)
        transcript = slug_dir / f'{session_id}.jsonl'
        transcript.write_text('\n'.join(lines) + '\n')
        return transcript

    def test_returns_all_records_in_order(self, tmp_path):
        """4 well-formed records (mixed types) → list of 4 dicts in order."""
        sid = 'sess-read-001'
        records_in = [
            {'type': 'system', 'content': 'init'},
            {'type': 'user', 'content': 'prompt'},
            {'type': 'assistant', 'content': [{'type': 'tool_use', 'name': 'Bash', 'input': {}}]},
            {'type': 'tool', 'content': 'result'},
        ]
        lines = [json.dumps(r) for r in records_in]
        self._write_transcript(tmp_path, sid, lines)
        result = read_transcript_records(
            config_dir=tmp_path, session_id=sid
        )
        assert isinstance(result, list)
        assert len(result) == 4
        # Verify order and content
        for i, rec in enumerate(records_in):
            assert result[i] == rec

    def test_truncated_final_line_skipped(self, tmp_path):
        """Truncated final line skipped; complete records returned."""
        sid = 'sess-read-002'
        complete = [
            {'type': 'user', 'content': 'hi'},
            {'type': 'assistant', 'content': 'hello'},
        ]
        lines = [json.dumps(r) for r in complete]
        lines.append('{"type": "assistant", "content": "trunc')  # truncated
        self._write_transcript(tmp_path, sid, lines)
        result = read_transcript_records(
            config_dir=tmp_path, session_id=sid
        )
        assert result == complete

    def test_absent_file_returns_none(self, tmp_path):
        """No matching transcript file → None."""
        sid = 'sess-absent-xyz'
        (tmp_path / 'projects' / 'proj').mkdir(parents=True, exist_ok=True)
        result = read_transcript_records(
            config_dir=tmp_path, session_id=sid
        )
        assert result is None


# ── invoke_with_cap_retry kwarg-forwarding tests ─────────────────────────────

@pytest.mark.asyncio
class TestInvokeWithCapRetryForwardsStartupGraceSecs:
    """invoke_with_cap_retry must forward startup_grace_secs via **invoke_kwargs."""

    async def test_startup_grace_secs_forwarded_to_invoke_fn(self):
        """invoke_with_cap_retry passes startup_grace_secs to the invoke_fn.

        startup_grace_secs travels through invoke_with_cap_retry's **invoke_kwargs
        to the invoke_fn.  This is structurally guaranteed by the passthrough, but
        an explicit test guards against an accidental pop() or filter in the future.
        """
        captured: dict = {}

        async def fake_invoke_fn(**kwargs):
            captured.update(kwargs)
            return AgentResult(success=True, output='ok')

        await invoke_with_cap_retry(
            None,  # no gate → fast path
            'test-label',
            invoke_fn=fake_invoke_fn,
            prompt='hi',
            startup_grace_secs=77.0,
        )

        assert captured.get('startup_grace_secs') == 77.0, (
            f'startup_grace_secs not forwarded to invoke_fn; captured kwargs: {captured}'
        )


# ── invoke_with_cap_retry backend forwarding (PRD harness-backend-reconnect T1) ──

@pytest.mark.asyncio
class TestBackendForwarding:
    """Two-way boundary test for `backend` forwarding (PRD Appendix A).

    Invariant 2: a custom ``invoke_fn`` (the multi-backend dispatcher) must
    receive ``backend`` — on both the no-gate fast path and the gated
    cap-retry path.  Invariants 1 & 3: the default ``invoke_claude_agent``
    path (used by callers with no ``invoke_fn``, e.g. the fused-memory
    reconciliation/curator caller) must keep today's exact call shape and
    must NEVER receive a ``backend`` kwarg — ``invoke_claude_agent`` has no
    such parameter, so an unconditional forward would raise ``TypeError``
    there.  All three are authored together: with no fix, Invariant 2 fails;
    with a naive unconditional forward, Invariants 1 & 3 fail.
    """

    async def test_custom_invoke_fn_receives_backend_no_gate(self):
        """A custom invoke_fn receives backend='codex' on the no-gate fast path."""
        captured: dict = {}

        async def spy(**kwargs):
            captured.update(kwargs)
            return _make_result()

        await invoke_with_cap_retry(
            None,  # no gate → fast path
            'lbl',
            invoke_fn=spy,
            backend='codex',
            prompt='hi',
            system_prompt='sp',
            cwd=Path('.'),
            model='gpt-5.4',
        )

        assert captured.get('backend') == 'codex', (
            f'backend not forwarded to invoke_fn on no-gate path; captured kwargs: {captured}'
        )

    async def test_custom_invoke_fn_receives_backend_with_gate(self):
        """A custom invoke_fn receives backend='codex' on the gated cap-retry path.

        Representative of the orchestrator, which always supplies a gate.
        make_gate_mock's detect_cap_hit defaults to False, so the spy runs
        exactly once with no retry/backoff.
        """
        captured: dict = {}

        async def spy(**kwargs):
            captured.update(kwargs)
            return _make_result()

        gate = make_gate_mock(account_count=1)

        await invoke_with_cap_retry(
            gate,
            'lbl',
            invoke_fn=spy,
            backend='codex',
            prompt='hi',
            system_prompt='sp',
            cwd=Path('.'),
            model='gpt-5.4',
        )

        assert captured.get('backend') == 'codex', (
            f'backend not forwarded to invoke_fn on gated path; captured kwargs: {captured}'
        )

    async def test_custom_invoke_fn_receives_default_backend_when_unset(self):
        """A custom invoke_fn receives the default backend='claude' when the
        caller omits `backend=` entirely.

        This is the most common orchestrator shape (e.g. harness.py's
        dispatch omits `backend=` and relies on the signature default) — a
        regression that dropped the default while guarding the codex-forward
        path would go uncaught without this.
        """
        captured: dict = {}

        async def spy(**kwargs):
            captured.update(kwargs)
            return _make_result()

        await invoke_with_cap_retry(
            None,  # no gate → fast path
            'lbl',
            invoke_fn=spy,
            # backend intentionally omitted — exercises the
            # `backend: str = 'claude'` default on invoke_with_cap_retry.
            prompt='hi',
            system_prompt='sp',
            cwd=Path('.'),
            model='gpt-5.4',
        )

        assert captured.get('backend') == 'claude', (
            f'default backend not forwarded to invoke_fn; captured kwargs: {captured}'
        )

    async def test_claude_default_shape_unchanged_and_no_backend_kwarg(self):
        """Default invoke_claude_agent path: call shape unchanged, no `backend` kwarg.

        Locks out the naive unconditional-forward fix: invoke_claude_agent
        has no `backend` parameter, so passing it would raise TypeError in
        production — breaking the fused-memory reconciliation/curator caller,
        which always dispatches through this default (no invoke_fn) path.
        """
        with patch(
            'shared.cli_invoke.invoke_claude_agent',
            new_callable=AsyncMock,
            return_value=_make_result(),
        ) as mock_invoke:
            await invoke_with_cap_retry(
                None,  # no gate → fast path
                'lbl',
                prompt='hi',
                system_prompt='sp',
                cwd=Path('.'),
                model='opus',
            )

        mock_invoke.assert_awaited_once()
        call_kwargs = mock_invoke.call_args.kwargs
        assert 'backend' not in call_kwargs, (
            f'invoke_claude_agent must never receive a backend kwarg; got: {call_kwargs}'
        )
        assert call_kwargs == {
            'prompt': 'hi',
            'system_prompt': 'sp',
            'cwd': Path('.'),
            'model': 'opus',
            'config_dir': None,
        }, f'invoke_claude_agent call shape changed unexpectedly: {call_kwargs}'

    async def test_claude_default_shape_unchanged_and_no_backend_kwarg_with_gate(self):
        """Gated-path variant: invoke_claude_agent still gets no `backend` kwarg.

        The forwarding guard (``if invoke_fn is not None:`` followed by
        ``invoke_kwargs.setdefault('backend', backend)``) sits once, before
        the no-gate/gate branch, so it should cover both dispatch sites. This
        confirms the gated cap-retry call site — not just the no-gate fast
        path — actually honors it, and pins the gated call shape (adds
        `oauth_token` from the leased slot) so a future change can't silently
        smuggle `backend` in alongside it.
        """
        gate = make_gate_mock(account_count=1)

        with patch(
            'shared.cli_invoke.invoke_claude_agent',
            new_callable=AsyncMock,
            return_value=_make_result(),
        ) as mock_invoke:
            await invoke_with_cap_retry(
                gate,
                'lbl',
                prompt='hi',
                system_prompt='sp',
                cwd=Path('.'),
                model='opus',
            )

        mock_invoke.assert_awaited_once()
        call_kwargs = mock_invoke.call_args.kwargs
        assert 'backend' not in call_kwargs, (
            f'invoke_claude_agent must never receive a backend kwarg (gated path); got: {call_kwargs}'
        )
        assert call_kwargs == {
            'prompt': 'hi',
            'system_prompt': 'sp',
            'cwd': Path('.'),
            'model': 'opus',
            'oauth_token': 'tok',
            'config_dir': None,
        }, f'invoke_claude_agent call shape changed unexpectedly (gated path): {call_kwargs}'


# ── Exact model id from the transcript (task 4826) ──────────────────────────

class TestDetectTranscriptModelId:
    """``detect_transcript_model_id(records)`` — the pure model-id detector.

    Answers "which model actually served this run?" from already-parsed
    transcript records, so it is unit-testable with no filesystem and can be
    called from the normal-exit seam that has already read them.
    """

    def test_reads_the_nested_message_model(self):
        """The real CLI shape nests it under ``record['message']['model']``."""
        records = [
            {'type': 'user', 'message': {'role': 'user'}},
            {'type': 'assistant', 'message': {'model': 'claude-opus-5'}},
        ]
        assert detect_transcript_model_id(records) == 'claude-opus-5'

    def test_reads_the_flat_model(self):
        """A flat ``record['model']`` is accepted too, as for content blocks: both read through ``transcript_fields.record_field``."""
        records = [{'type': 'assistant', 'model': 'claude-sonnet-5'}]
        assert detect_transcript_model_id(records) == 'claude-sonnet-5'

    def test_nested_wins_over_flat(self):
        records = [
            {
                'type': 'assistant',
                'model': 'claude-sonnet-5',
                'message': {'model': 'claude-opus-5'},
            },
        ]
        assert detect_transcript_model_id(records) == 'claude-opus-5'

    def test_returns_the_last_of_several_differing_ids(self):
        """A run that fails over or is downgraded mid-flight ends on the model
        that actually produced the final output — that is the one to attribute."""
        records = [
            {'type': 'assistant', 'message': {'model': 'claude-opus-5'}},
            {'type': 'user', 'message': {'role': 'user'}},
            {'type': 'assistant', 'message': {'model': 'claude-sonnet-5'}},
        ]
        assert detect_transcript_model_id(records) == 'claude-sonnet-5'

    def test_skips_the_synthetic_sentinel(self):
        """``<synthetic>`` is not a model — the nearest real id is returned."""
        records = [
            {'type': 'assistant', 'message': {'model': 'claude-opus-5'}},
            {'type': 'assistant', 'message': {'model': '<synthetic>'}},
        ]
        assert detect_transcript_model_id(records) == 'claude-opus-5'

    def test_synthetic_only_returns_none(self):
        """The observed stub-transcript shape: no real id was ever served."""
        records = [
            {'type': 'assistant', 'message': {'model': '<synthetic>'}},
            {'type': 'assistant', 'message': {'model': '<synthetic>'}},
        ]
        assert detect_transcript_model_id(records) is None

    def test_empty_records_return_none(self):
        assert detect_transcript_model_id([]) is None

    def test_no_assistant_records_return_none(self):
        records = [
            {'type': 'user', 'message': {'model': 'claude-opus-5'}},
            {'type': 'system', 'model': 'claude-opus-5'},
        ]
        assert detect_transcript_model_id(records) is None

    def test_non_dict_record_is_skipped_not_raised(self):
        records = [
            'not a dict',
            None,
            42,
            {'type': 'assistant', 'message': {'model': 'claude-opus-5'}},
        ]
        assert detect_transcript_model_id(records) == 'claude-opus-5'

    def test_non_string_and_empty_values_are_skipped(self):
        records = [
            {'type': 'assistant', 'message': {'model': 'claude-opus-5'}},
            {'type': 'assistant', 'message': {'model': ''}},
            {'type': 'assistant', 'message': {'model': 123}},
            {'type': 'assistant', 'message': {'model': None}},
        ]
        assert detect_transcript_model_id(records) == 'claude-opus-5'

    def test_assistant_record_without_a_model_is_skipped(self):
        records = [
            {'type': 'assistant', 'message': {'model': 'claude-opus-5'}},
            {'type': 'assistant', 'message': {'role': 'assistant'}},
            {'type': 'assistant'},
        ]
        assert detect_transcript_model_id(records) == 'claude-opus-5'


class TestTranscriptModelIdForSession:
    """``transcript_model_id_for_session(config_dir, session_id)`` — the wrapper.

    Mirrors ``ended_awaiting_background_for_session``: delegate to
    ``read_transcript_records``, fail safe to None, never raise.
    """

    def _write_transcript(self, base: Path, session_id: str, lines: list[str]) -> Path:
        slug_dir = base / 'projects' / 'myproject'
        slug_dir.mkdir(parents=True, exist_ok=True)
        transcript = slug_dir / f'{session_id}.jsonl'
        transcript.write_text('\n'.join(lines) + '\n')
        return transcript

    def test_finds_the_id_on_disk(self, tmp_path):
        sid = 'sess-model-001'
        self._write_transcript(
            tmp_path,
            sid,
            [
                json.dumps({'type': 'system', 'content': 'init'}),
                json.dumps({'type': 'assistant', 'message': {'model': 'claude-opus-5'}}),
            ],
        )
        assert transcript_model_id_for_session(tmp_path, sid) == 'claude-opus-5'

    def test_absent_transcript_returns_none(self, tmp_path):
        (tmp_path / 'projects' / 'myproject').mkdir(parents=True, exist_ok=True)
        assert transcript_model_id_for_session(tmp_path, 'sess-absent') is None

    def test_truncated_trailing_line_is_tolerated(self, tmp_path):
        """A SIGKILL-truncated final line must not lose the id already recorded."""
        sid = 'sess-model-002'
        self._write_transcript(
            tmp_path,
            sid,
            [
                json.dumps({'type': 'assistant', 'message': {'model': 'claude-sonnet-5'}}),
                '{"type": "assistant", "message": {"model": "claude-op',  # truncated
            ],
        )
        assert transcript_model_id_for_session(tmp_path, sid) == 'claude-sonnet-5'

    def test_transcript_with_no_model_returns_none(self, tmp_path):
        sid = 'sess-model-003'
        self._write_transcript(
            tmp_path,
            sid,
            [json.dumps({'type': 'user', 'content': 'hi'})],
        )
        assert transcript_model_id_for_session(tmp_path, sid) is None


class TestModelIdFieldDefaults:
    def test_subprocess_result_defaults_model_id_none(self):
        r = SubprocessResult(stdout='', stderr='', returncode=0, duration_ms=10)
        assert r.model_id is None

    def test_agent_result_defaults_model_id_none(self):
        r = AgentResult(success=True, output='ok')
        assert r.model_id is None


class TestParseClaudeOutputPropagatesModelId:
    """``model_id`` reaches AgentResult on EVERY ``parse_claude_output`` branch.

    The empty-output branch matters most: a cap-killed or timed-out run
    frequently lands there, and that is exactly the run whose served model a
    saturation analysis needs to attribute.
    """

    @pytest.mark.parametrize(
        'stdout,returncode,timed_out',
        [
            ('', -15, True),
            ('not valid json', 1, False),
            (CLAUDE_VALID_JSON_STDOUT, 0, False),
        ],
        ids=['empty_stdout', 'json_decode_error', 'normal_parse'],
    )
    def test_model_id_propagates(self, stdout, returncode, timed_out):
        sub = SubprocessResult(
            stdout=stdout, stderr='', returncode=returncode, duration_ms=100,
            timed_out=timed_out, model_id='claude-sonnet-5',
        )
        assert parse_claude_output(sub).model_id == 'claude-sonnet-5'

    @pytest.mark.parametrize(
        'stdout,returncode',
        [('', 1), ('not valid json', 1), (CLAUDE_VALID_JSON_STDOUT, 0)],
        ids=['empty_stdout', 'json_decode_error', 'normal_parse'],
    )
    def test_model_id_defaults_to_none(self, stdout, returncode):
        sub = SubprocessResult(stdout=stdout, stderr='', returncode=returncode, duration_ms=100)
        assert parse_claude_output(sub).model_id is None

    def test_model_id_is_not_the_caller_alias(self):
        """The exact served id is carried verbatim; it is never back-filled
        from the caller-supplied lineage alias the envelope knows nothing of."""
        sub = SubprocessResult(
            stdout=CLAUDE_VALID_JSON_STDOUT, stderr='', returncode=0, duration_ms=100,
            model_id='claude-opus-5',
        )
        agent = parse_claude_output(sub)
        assert agent.model_id == 'claude-opus-5'
        assert agent.model_id != 'opus'


# ── classify_cap_kill: was this run ended by a configured ceiling? (task 4826) ─


def _cap_result(**overrides: Any) -> AgentResult:
    fields: dict[str, Any] = {'success': False, 'output': ''}
    fields.update(overrides)
    return AgentResult(**fields)


class TestClassifyCapKill:
    """``classify_cap_kill(result, *, budget_usd, max_turns, backend)`` names
    which configured ceiling ended a run — ``'budget'`` | ``'turns'`` — or None.

    The CLI subtype is authoritative; the numeric comparison is only a
    fallback for a FAILED claude run whose subtype is inconclusive.
    """

    @pytest.mark.parametrize(
        'subtype,expected',
        [('error_max_budget_usd', CapReason.BUDGET), ('error_max_turns', CapReason.TURNS)],
    )
    def test_returns_the_cap_reason_vocabulary(self, subtype, expected):
        reason = classify_cap_kill(_cap_result(subtype=subtype), budget_usd=5.0, max_turns=50)
        assert reason is expected

    @pytest.mark.parametrize('backend', ['codex', 'gemini', 'pi'])
    def test_non_claude_failed_run_past_both_ceilings_is_not_a_cap_kill(self, backend):
        """codex/gemini/pi enforce neither ceiling, so no ceiling ended a run of
        theirs however far its (estimated) cost or turn count went past one."""
        result = _cap_result(subtype='', cost_usd=9.0, turns=80, agentic_turns=80)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50, backend=backend) is None

    def test_claude_is_the_default_backend(self):
        result = _cap_result(subtype='', cost_usd=9.0, turns=3)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == CapReason.BUDGET

    def test_budget_subtype_is_budget(self):
        result = _cap_result(subtype='error_max_budget_usd', cost_usd=5.01)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=100) == 'budget'

    def test_turns_subtype_is_turns(self):
        result = _cap_result(subtype='error_max_turns', turns=100)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=100) == 'turns'

    def test_budget_subtype_holds_with_no_ceilings_known(self):
        result = _cap_result(subtype='error_max_budget_usd')
        assert classify_cap_kill(result, budget_usd=None, max_turns=None) == 'budget'

    def test_turns_subtype_holds_with_no_ceilings_known(self):
        result = _cap_result(subtype='error_max_turns')
        assert classify_cap_kill(result, budget_usd=None, max_turns=None) == 'turns'

    def test_budget_subtype_outranks_contradicting_arithmetic(self):
        """Cost far under the budget and turns AT the turn ceiling: the
        subtype still says budget, and the subtype wins."""
        result = _cap_result(subtype='error_max_budget_usd', cost_usd=0.10, turns=50)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'budget'

    def test_turns_subtype_outranks_contradicting_arithmetic(self):
        """Cost OVER the budget, which the fallback would call 'budget': the
        subtype says turns, and the subtype wins."""
        result = _cap_result(subtype='error_max_turns', cost_usd=9.0, turns=3)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'turns'

    def test_turns_subtype_counts_even_when_schema_salvaged(self):
        """A schema-salvaged run is reported success=True, but the CLI still
        ended it at the turn ceiling — the subtype is not gated on success."""
        result = _cap_result(
            success=True, subtype='error_max_turns', schema_salvaged=True, turns=50,
        )
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'turns'

    def test_successful_run_at_both_ceilings_is_not_a_cap_kill(self):
        """The false-positive guard: a healthy run that spends its full budget
        and uses every turn finished on its own terms."""
        result = _cap_result(
            success=True, subtype='success', cost_usd=5.0, turns=50, agentic_turns=50,
        )
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) is None

    def test_successful_run_over_both_ceilings_is_not_a_cap_kill(self):
        result = _cap_result(
            success=True, subtype='success', cost_usd=7.5, turns=80, agentic_turns=80,
        )
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) is None

    def test_plain_failure_under_ceilings_is_not_a_cap_kill(self):
        result = _cap_result(subtype='error_during_execution', cost_usd=0.4, turns=3)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) is None

    def test_failed_run_over_budget_with_inconclusive_subtype_is_budget(self):
        result = _cap_result(subtype='error_during_execution', cost_usd=5.2, turns=3)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'budget'

    def test_failed_run_over_turns_with_inconclusive_subtype_is_turns(self):
        result = _cap_result(subtype='', cost_usd=0.4, agentic_turns=51)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'turns'

    def test_budget_wins_when_both_fallbacks_fire(self):
        """Documented precedence: when a failed run is over BOTH ceilings with
        an inconclusive subtype, the budget ceiling is reported."""
        result = _cap_result(subtype='error_during_execution', cost_usd=6.0, turns=60)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'budget'

    def test_exact_budget_equality_is_a_hit(self):
        result = _cap_result(subtype='error_during_execution', cost_usd=5.0, turns=3)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'budget'

    def test_exact_turns_equality_is_a_hit(self):
        result = _cap_result(subtype='error_during_execution', cost_usd=0.4, agentic_turns=50)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'turns'

    def test_none_budget_disables_the_budget_fallback(self):
        result = _cap_result(subtype='error_during_execution', cost_usd=1_000.0, turns=3)
        assert classify_cap_kill(result, budget_usd=None, max_turns=50) is None

    def test_none_budget_falls_through_to_the_turns_fallback(self):
        result = _cap_result(subtype='error_during_execution', cost_usd=1_000.0, agentic_turns=50)
        assert classify_cap_kill(result, budget_usd=None, max_turns=50) == 'turns'

    def test_none_max_turns_disables_the_turns_fallback(self):
        result = _cap_result(subtype='error_during_execution', cost_usd=0.4, agentic_turns=10_000)
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=None) is None

    def test_both_ceilings_none_never_raises(self):
        result = _cap_result(
            subtype='error_during_execution', cost_usd=1_000.0, agentic_turns=10_000,
        )
        assert classify_cap_kill(result, budget_usd=None, max_turns=None) is None

    def test_many_tool_results_in_few_round_trips_is_not_a_turn_cap_kill(self):
        """num_turns counts tool results, so parallel tool calls push it past
        the cap while the round-trips the cap bounds stay well under it."""
        result = _cap_result(
            subtype='error_during_execution', cost_usd=0.4, turns=60, agentic_turns=20,
        )
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) is None

    def test_unknown_agentic_turns_is_not_a_turn_cap_kill(self):
        """An unreadable transcript leaves the round-trips unknown, and an
        unknown demand is no more a cap hit than an unknown ceiling is."""
        result = _cap_result(
            subtype='error_during_execution', cost_usd=0.4, turns=60, agentic_turns=None,
        )
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) is None

    def test_round_trips_at_the_cap_is_turns_whatever_num_turns_says(self):
        result = _cap_result(
            subtype='error_during_execution', cost_usd=0.4, turns=3, agentic_turns=50,
        )
        assert classify_cap_kill(result, budget_usd=5.0, max_turns=50) == 'turns'
