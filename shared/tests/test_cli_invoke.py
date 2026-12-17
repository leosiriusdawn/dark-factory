"""Tests for the retry loop, shared.cli_invoke.invoke_with_cap_retry, and nothing else.

Each test drives the loop through its public seams: ``invoke_fn=`` for the
dispatch, ``clock=`` (a ``FakeClock``-backed ``RetryClock``) for its waits and
patience, ``make_gate_mock(verdicts=...)`` for each attempt's account verdict,
and ``runner=`` where the real default dispatcher must run.  The subjects that
used to share this file have their own: the runner in test_claude_runner*.py,
the result leaf in test_cli_result.py, failure classification in
test_agent_failure.py, the transcript readers in test_transcript.py and binary
resolution in test_build_claude_argv.py.
"""

from __future__ import annotations

import json
import logging
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from _transcript_fixtures import assert_no_hook_errors, take_hook_errors

from shared.cap_markers import REAL_CLI_CAP_HIT_MESSAGES
from shared.cli_invoke import (
    _CAP_HIT_COOLDOWN_SECS,
    _MAX_CAP_COOLDOWN_SECS,
    CAP_HIT_RESUME_PROMPT,
    RetryClock,
    invoke_with_cap_retry,
)
from shared.cli_result import AgentResult
from shared.testing import make_gate_mock
from shared.testing_cli_runner import RecordingRunner, canned_claude_result, pin_claude_binary
from shared.testing_fake_clock import FakeClock
from shared.testing_resume_rejection import measured_resume_rejection
from shared.usage_gate import AccountVerdict

pytestmark = pytest.mark.medium


@pytest.fixture(autouse=True)
def _no_swallowed_hook_errors():
    """Fail a test whose ObservedConfigDir hook raised (the locator swallows it)."""
    take_hook_errors()
    yield
    assert_no_hook_errors()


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

        invoke_fn = AsyncMock(return_value=result)
        got = await invoke_with_cap_retry(gate, 'test-label', prompt='hi', invoke_fn=invoke_fn)

        assert got.account_name == 'acct-a'

    async def test_account_name_none_coerced_to_empty(self):
        """When active_account_name is None, result.account_name is ''."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(return_value='token-a'),
            active_account_name=None,
        )

        result = _make_result()

        invoke_fn = AsyncMock(return_value=result)
        got = await invoke_with_cap_retry(gate, 'test-label', prompt='hi', invoke_fn=invoke_fn)

        assert got.account_name == ''

    async def test_account_name_reflects_failover_account(self):
        """After cap hit + failover, account_name reflects the retry account."""
        from unittest.mock import PropertyMock

        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=['token-a', 'token-b']),
            verdicts=[AccountVerdict.CAPPED, AccountVerdict.SERVED],
        )
        # active_account_name is read on each loop iteration (slot
        # __aenter__ captures it, and the cap-hit path logs it).
        type(gate).active_account_name = PropertyMock(
            side_effect=['acct-a', 'acct-b', 'acct-b', 'acct-b'],
        )

        result = _make_result()

        invoke_fn = AsyncMock(side_effect=[_make_cap_result(), result])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        got = await invoke_with_cap_retry(
            gate, 'test-label', prompt='hi', invoke_fn=invoke_fn, clock=clock,
        )

        assert got.account_name == 'acct-b'


@pytest.mark.asyncio
class TestAccountNameNoGate:

    async def test_account_name_empty_without_gate(self):
        """When usage_gate=None, result.account_name is ''."""
        result = _make_result()

        invoke_fn = AsyncMock(return_value=result)
        got = await invoke_with_cap_retry(None, 'test-label', prompt='hi', invoke_fn=invoke_fn)

        assert got.account_name == ''


@pytest.mark.asyncio
class TestCapHitBackoff:

    async def test_sleeps_before_retry_on_cap_hit(self):
        """invoke_with_cap_retry sleeps _CAP_HIT_COOLDOWN_SECS on cap hit."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=['token-a', 'token-b']),
            verdicts=[AccountVerdict.CAPPED, AccountVerdict.SERVED],
            active_account_name='acct-b',
        )

        result = _make_result()

        mock_invoke = AsyncMock(side_effect=[_make_cap_result(), result])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        got = await invoke_with_cap_retry(
            gate, 'test-label', prompt='hi', invoke_fn=mock_invoke, clock=clock,
        )

        assert fake.sleeps == (_CAP_HIT_COOLDOWN_SECS,)
        assert mock_invoke.call_count == 2
        assert got.success is True

    async def test_no_sleep_when_no_cap_hit(self):
        """No sleep when invocation succeeds on first try."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(return_value='token-a'),
        )

        result = _make_result()

        invoke_fn = AsyncMock(return_value=result)
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        got = await invoke_with_cap_retry(
            gate, 'test-label', prompt='hi', invoke_fn=invoke_fn, clock=clock,
        )

        assert fake.sleeps == ()
        assert got.success is True

    async def test_multiple_cap_hits_within_first_cycle_use_base_cooldown(self):
        """Cap hits within the first cycle through accounts use base cooldown."""
        gate = make_gate_mock(
            account_count=3,  # 3 accounts → first 3 hits are cycle 0
            before_invoke=AsyncMock(
                side_effect=['token-a', 'token-b', 'token-c'],
            ),
            verdicts=[AccountVerdict.CAPPED, AccountVerdict.CAPPED, AccountVerdict.SERVED],
            active_account_name='next-acct',
        )

        result = _make_result()

        invoke_fn = AsyncMock(side_effect=[_make_cap_result()] * 2 + [result])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        await invoke_with_cap_retry(
            gate, 'test-label', prompt='hi', invoke_fn=invoke_fn, clock=clock,
        )

        assert len(fake.sleeps) == 2
        for slept in fake.sleeps:
            assert slept == _CAP_HIT_COOLDOWN_SECS

    async def test_backoff_escalates_after_full_account_cycle(self):
        """Cooldown doubles after cycling through all accounts once."""
        gate = make_gate_mock(
            account_count=2,  # 2 accounts → cycle boundary at hit 2
            before_invoke=AsyncMock(
                side_effect=['token-a', 'token-b', 'token-a', 'token-b'],
            ),
            # 3 cap hits then success: hits 1-2 are cycle 0 (5s), hit 3 is cycle 1 (10s)
            verdicts=[AccountVerdict.CAPPED, AccountVerdict.CAPPED, AccountVerdict.CAPPED, AccountVerdict.SERVED],
            active_account_name='next-acct',
        )

        result = _make_result()

        invoke_fn = AsyncMock(side_effect=[_make_cap_result()] * 3 + [result])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        await invoke_with_cap_retry(
            gate, 'test-label', prompt='hi', invoke_fn=invoke_fn, clock=clock,
        )

        assert len(fake.sleeps) == 3
        sleeps = list(fake.sleeps)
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
            verdicts=[AccountVerdict.CAPPED] * num_hits + [AccountVerdict.SERVED],
            active_account_name='acct-a',
        )

        result = _make_result()

        invoke_fn = AsyncMock(side_effect=[_make_cap_result()] * num_hits + [result])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        await invoke_with_cap_retry(
            gate, 'test-label', prompt='hi', invoke_fn=invoke_fn, clock=clock,
        )

        sleeps = list(fake.sleeps)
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

        invoke_fn = AsyncMock(return_value=result)
        await invoke_with_cap_retry(
            gate, 'test-label',
            cost_store=cost_store, run_id='run-1', task_id='t-1',
            project_id='proj-1', role='implementer',
            prompt='hi', model='sonnet', invoke_fn=invoke_fn,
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

        invoke_fn = AsyncMock(return_value=result)
        got = await invoke_with_cap_retry(gate, 'test-label', prompt='hi', invoke_fn=invoke_fn)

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

        invoke_fn = AsyncMock(return_value=result)
        with caplog.at_level(logging.WARNING):
            got = await invoke_with_cap_retry(
                gate, 'test-label',
                cost_store=cost_store, prompt='hi', invoke_fn=invoke_fn,
            )

        assert got.success is True
        assert 'Failed to save invocation cost' in caplog.text

    async def test_capped_false_on_successful_invocation(self):
        """capped=False on save_invocation even after prior cap hits."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=['token-a', 'token-b']),
            verdicts=[AccountVerdict.SERVED],
            active_account_name='acct-b',
        )

        cost_store = MagicMock()
        cost_store.save_invocation = AsyncMock()
        cost_store.save_account_event = AsyncMock()

        result = _make_result()

        invoke_fn = AsyncMock(return_value=result)
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        await invoke_with_cap_retry(
            gate, 'test-label',
            cost_store=cost_store, prompt='hi', invoke_fn=invoke_fn, clock=clock,
        )

        assert cost_store.save_invocation.call_args.kwargs['capped'] is False


@pytest.mark.asyncio
class TestCapHitResume:

    async def test_resume_session_id_passed_on_cap_hit(self):
        """Cap hit with session_id in result → second invoke uses --resume."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=['token-a', 'token-b']),
            verdicts=[AccountVerdict.CAPPED, AccountVerdict.SERVED],
            active_account_name='acct-b',
        )

        capped_result = _make_cap_result(session_id='sess-123')
        ok_result = _make_result()

        mock_invoke = AsyncMock(side_effect=[capped_result, ok_result])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        await invoke_with_cap_retry(
            gate, 'test-label', prompt='do stuff', invoke_fn=mock_invoke, clock=clock,
        )

        assert mock_invoke.call_count == 2
        second_call = mock_invoke.call_args_list[1]
        assert second_call.kwargs.get('resume_session_id') == 'sess-123'
        assert second_call.kwargs.get('prompt') == CAP_HIT_RESUME_PROMPT

    async def test_fresh_start_when_no_session_id(self):
        """Cap hit with empty session_id → second invoke uses original prompt."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=['token-a', 'token-b']),
            verdicts=[AccountVerdict.CAPPED, AccountVerdict.SERVED],
            active_account_name='acct-b',
        )

        capped_result = _make_cap_result(session_id='')
        ok_result = _make_result()

        mock_invoke = AsyncMock(side_effect=[capped_result, ok_result])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        await invoke_with_cap_retry(
            gate, 'test-label', prompt='do stuff', invoke_fn=mock_invoke, clock=clock,
        )

        second_call = mock_invoke.call_args_list[1]
        assert 'resume_session_id' not in second_call.kwargs
        assert second_call.kwargs.get('prompt') == 'do stuff'

    async def test_resume_failure_falls_back_to_fresh(self):
        """The CLI rejects the re-armed resume → retry with original prompt."""
        gate = make_gate_mock(
            account_count=2,
            before_invoke=AsyncMock(side_effect=['token-a', 'token-b', 'token-a']),
            verdicts=[AccountVerdict.CAPPED, AccountVerdict.NOT_ACCOUNT, AccountVerdict.SERVED],
            active_account_name='acct-b',
        )

        capped_result = _make_cap_result(session_id='sess-123')
        failed_resume = measured_resume_rejection('sess-123')
        ok_result = _make_result()

        mock_invoke = AsyncMock(side_effect=[capped_result, failed_resume, ok_result])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        got = await invoke_with_cap_retry(
            gate, 'test-label', prompt='do stuff', invoke_fn=mock_invoke, clock=clock,
        )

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
            verdicts=[AccountVerdict.CAPPED, AccountVerdict.CAPPED, AccountVerdict.SERVED],
            active_account_name='next',
        )

        r1 = _make_cap_result(session_id='sess-1')
        r2 = _make_cap_result(session_id='sess-2')
        r3 = _make_result()

        mock_invoke = AsyncMock(side_effect=[r1, r2, r3])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        await invoke_with_cap_retry(
            gate, 'test-label', prompt='original prompt here', invoke_fn=mock_invoke, clock=clock,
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
            verdicts=[AccountVerdict.NOT_ACCOUNT, AccountVerdict.SERVED],
            active_account_name='acct',
        )

        failed_resume = measured_resume_rejection('sess-orig')
        ok_result = _make_result()

        mock_invoke = AsyncMock(side_effect=[failed_resume, ok_result])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        await invoke_with_cap_retry(
            gate, 'test-label',
            prompt='do stuff',
            session_id='sess-orig',
            resume_session_id='sess-orig', invoke_fn=mock_invoke, clock=clock,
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
            verdicts=[AccountVerdict.NOT_ACCOUNT, AccountVerdict.SERVED],
            active_account_name='acct',
        )
        failed_resume = measured_resume_rejection('sess-lost')
        ok_result = _make_result()

        mock_invoke = AsyncMock(side_effect=[failed_resume, ok_result])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        got = await invoke_with_cap_retry(
            gate, 'test-label',
            prompt='do stuff',
            resume_session_id='sess-lost', invoke_fn=mock_invoke, clock=clock,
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
            verdicts=[AccountVerdict.NOT_ACCOUNT, AccountVerdict.CAPPED, AccountVerdict.NOT_ACCOUNT, AccountVerdict.SERVED],
            active_account_name='acct-b',
        )
        failed_resume_1 = measured_resume_rejection('sess-lost')
        capped = _make_cap_result(session_id='sess-capped')
        failed_resume_2 = measured_resume_rejection('sess-capped')
        ok_result = _make_result()

        mock_invoke = AsyncMock(side_effect=[failed_resume_1, capped, failed_resume_2, ok_result])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        got = await invoke_with_cap_retry(
            gate, 'test-label',
            prompt='do stuff',
            resume_session_id='sess-lost', invoke_fn=mock_invoke, clock=clock,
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
        gate = make_gate_mock(verdicts=[AccountVerdict.SERVED])
        ok_result = _make_result()

        mock_invoke = AsyncMock(return_value=ok_result)
        got = await invoke_with_cap_retry(
            gate, 'test-label', prompt='do stuff', invoke_fn=mock_invoke,
        )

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
        gate = make_gate_mock(verdicts=[AccountVerdict.SERVED])
        ok_result = _make_result()

        mock_invoke = AsyncMock(return_value=ok_result)
        got = await invoke_with_cap_retry(
            gate, 'test-label', prompt='do stuff', resume_session_id='sess-ok', invoke_fn=mock_invoke,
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
            verdicts=[AccountVerdict.NOT_ACCOUNT],
            active_account_name='acct',
        )

        progress_timeout = _make_result(
            success=False, output='', timed_out=True, transcript_turns=7,
            session_id='sess-123',
        )
        ok_result = _make_result()

        mock_invoke = AsyncMock(side_effect=[progress_timeout, ok_result])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        got = await invoke_with_cap_retry(
            gate, 'test-label',
            prompt='do stuff',
            resume_session_id='sess-orig', invoke_fn=mock_invoke, clock=clock,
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
            verdicts=[AccountVerdict.NOT_ACCOUNT, AccountVerdict.SERVED],
            active_account_name='acct',
        )

        zero_output_timeout = _make_result(
            success=False, output='', timed_out=True, transcript_turns=0,
            session_id='sess-123',
        )
        ok_result = _make_result()

        mock_invoke = AsyncMock(side_effect=[zero_output_timeout, ok_result])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        got = await invoke_with_cap_retry(
            gate, 'test-label',
            prompt='real prompt',
            resume_session_id='sess-orig', invoke_fn=mock_invoke, clock=clock,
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
            verdicts=[AccountVerdict.NOT_ACCOUNT, AccountVerdict.SERVED],
            active_account_name='acct',
        )

        failed_resume = measured_resume_rejection('sess-xyz')
        ok_result = _make_result()

        mock_invoke = AsyncMock(side_effect=[failed_resume, ok_result])
        got = await invoke_with_cap_retry(
            gate, 'test-label',
            prompt='real task prompt',
            resume_session_id='sess-xyz', invoke_fn=mock_invoke,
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
        gate = make_gate_mock(verdicts=[AccountVerdict.NOT_ACCOUNT])
        gate._handle_cap_detected = MagicMock(return_value=True)
        result = _make_result(
            success=False, cost_usd=0, turns=0, duration_ms=300,
            stderr='Error: is already in use foo bar',
        )
        mock_invoke = AsyncMock(return_value=result)
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        got = await invoke_with_cap_retry(
            gate, 'lbl', prompt='hi', invoke_fn=mock_invoke, clock=clock,
        )

        mock_invoke.assert_awaited_once()
        gate._handle_cap_detected.assert_not_called()
        assert fake.sleeps == ()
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
        gate = make_gate_mock(verdicts=[AccountVerdict.NOT_ACCOUNT])
        gate._handle_cap_detected = MagicMock(return_value=True)
        result = _make_result(
            success=False, cost_usd=0, turns=1, duration_ms=400,
            stderr=(
                'No conversation found with session ID: '
                '4aed993b-20c0-4b91-a8dd-60180e7db2e0'
            ),
        )
        mock_invoke = AsyncMock(return_value=result)
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        got = await invoke_with_cap_retry(
            gate, 'lbl', prompt='hi', invoke_fn=mock_invoke, clock=clock,
        )

        mock_invoke.assert_awaited_once()
        gate._handle_cap_detected.assert_not_called()
        assert fake.sleeps == ()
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
        mock_invoke = AsyncMock(side_effect=[auth_failed, ok])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        got = await invoke_with_cap_retry(
            gate, 'lbl', prompt='hi', invoke_fn=mock_invoke, clock=clock,
        )

        assert got.success is True
        assert mock_invoke.await_count == 2
        gate._handle_auth_failure.assert_called_once()
        assert fake.sleeps == ()

    async def test_zero_output_wedge_on_resume_clears_session(self):
        """A zero-output timed-out result on a caller-initiated resume clears
        the wedged resume_session_id and retries fresh with the original
        prompt.
        """
        gate = make_gate_mock(verdicts=[AccountVerdict.NOT_ACCOUNT, AccountVerdict.SERVED])
        wedge = AgentResult(
            success=False, output='', cost_usd=0.0,
            duration_ms=300_000, turns=0, session_id='wedged-Y',
            timed_out=True, transcript_turns=0,
        )
        ok = _make_result(success=True, cost_usd=0.5)
        mock_invoke = AsyncMock(side_effect=[wedge, ok])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        got = await invoke_with_cap_retry(
            gate, 'lbl', prompt='real-prompt', resume_session_id='wedged-Y', invoke_fn=mock_invoke, clock=clock,
        )

        assert got.success is True
        assert mock_invoke.await_count == 2
        second = mock_invoke.call_args_list[1]
        assert second.kwargs.get('resume_session_id') is None
        assert second.kwargs.get('prompt') == 'real-prompt'


# ---------------------------------------------------------------------------
# Periodic cap_wait log
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
class TestCapWaitPeriodicLog:
    """Periodic structured cap_wait JSON line emitted during exact-detect cap-hit waits.

    Verifies: JSON structure and keys, task_id field, soonest_open_at (from
    UsageGate.soonest_resets_at), and ~10-min throttling (600 s window).
    RED until step-8 adds the logging logic.
    """

    def _exact_hit_gate(self, hits: int, *, soonest_resets_at=None) -> MagicMock:
        """Gate mock: a CAPPED verdict for *hits* attempts, then SERVED."""
        gate = make_gate_mock(
            verdicts=[AccountVerdict.CAPPED] * hits + [AccountVerdict.SERVED],
        )
        gate.soonest_resets_at = soonest_resets_at
        return gate

    async def test_cap_wait_json_line_emitted_on_first_hit(self, caplog):
        """First exact-detect cap hit emits a cap_wait JSON line at WARNING level."""
        gate = self._exact_hit_gate(hits=1)

        invoke_fn = AsyncMock(side_effect=[_make_cap_result()] + [_make_result()])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        with caplog.at_level(logging.WARNING, logger='shared.cli_invoke'):
            await invoke_with_cap_retry(
                gate, 'my-task', prompt='hi', cap_wait_sanity_secs=None, invoke_fn=invoke_fn, clock=clock,
            )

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

        invoke_fn = AsyncMock(side_effect=[_make_cap_result()] + [_make_result()])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        with caplog.at_level(logging.WARNING, logger='shared.cli_invoke'):
            await invoke_with_cap_retry(
                gate, label, prompt='hi', cap_wait_sanity_secs=None, invoke_fn=invoke_fn, clock=clock,
            )

        lines = [msg for msg in caplog.messages if '"event"' in msg and 'cap_wait' in msg]
        assert lines
        assert json.loads(lines[0])['label'] == label

    async def test_cap_wait_soonest_open_at_is_iso_of_gate_resets_at(self, caplog):
        """soonest_open_at is the ISO-8601 string of gate.soonest_resets_at when known."""
        reset_dt = datetime(2025, 6, 1, 8, 0, 0, tzinfo=UTC)
        gate = self._exact_hit_gate(hits=1, soonest_resets_at=reset_dt)

        invoke_fn = AsyncMock(side_effect=[_make_cap_result()] + [_make_result()])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        with caplog.at_level(logging.WARNING, logger='shared.cli_invoke'):
            await invoke_with_cap_retry(
                gate, 'task-x', prompt='hi', cap_wait_sanity_secs=None, invoke_fn=invoke_fn, clock=clock,
            )

        lines = [msg for msg in caplog.messages if '"event"' in msg and 'cap_wait' in msg]
        assert lines
        assert json.loads(lines[0])['soonest_open_at'] == reset_dt.isoformat()

    async def test_cap_wait_soonest_open_at_null_when_unknown(self, caplog):
        """soonest_open_at is null in the JSON when gate.soonest_resets_at is None."""
        gate = self._exact_hit_gate(hits=1, soonest_resets_at=None)

        invoke_fn = AsyncMock(side_effect=[_make_cap_result()] + [_make_result()])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        with caplog.at_level(logging.WARNING, logger='shared.cli_invoke'):
            await invoke_with_cap_retry(
                gate, 'task-x', prompt='hi', cap_wait_sanity_secs=None, invoke_fn=invoke_fn, clock=clock,
            )

        lines = [msg for msg in caplog.messages if '"event"' in msg and 'cap_wait' in msg]
        assert lines
        assert json.loads(lines[0])['soonest_open_at'] is None

    async def test_cap_wait_throttled_single_log_within_600s(self, caplog):
        """Three consecutive cap hits within a <600 s window emit exactly ONE log line."""
        gate = self._exact_hit_gate(hits=3)

        invoke_fn = AsyncMock(side_effect=[_make_cap_result()] * 3 + [_make_result()])
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        with caplog.at_level(logging.WARNING, logger='shared.cli_invoke'):
            await invoke_with_cap_retry(
                gate, 'task', prompt='hi', cap_wait_sanity_secs=None, invoke_fn=invoke_fn, clock=clock,
            )

        lines = [msg for msg in caplog.messages if '"event"' in msg and 'cap_wait' in msg]
        assert len(lines) == 1, (
            f'Expected exactly 1 cap_wait log within 600 s window, got {len(lines)}: {lines}'
        )

    async def test_cap_wait_second_log_after_600s(self, caplog):
        """A second cap_wait log is emitted after >=600 s have elapsed since the first."""
        gate = self._exact_hit_gate(hits=3)

        # Each attempt advances the fake clock before it returns; the loop's
        # cooldowns (5 s, 10 s) advance it too:
        #   hit-1 at t=0          → log emitted (last=0)
        #   hit-2 at t=5+295=300  → 300−0 < 600 → throttled
        #   hit-3 at t=310+395=705 → 705−0 >= 600 → log emitted
        fake = FakeClock()
        clock = RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
        results = iter([_make_cap_result()] * 3 + [_make_result()])
        advances = iter([0.0, 295.0, 395.0, 0.0])

        async def invoke_fn(**_kwargs):
            fake.advance(next(advances))
            return next(results)

        with caplog.at_level(logging.WARNING, logger='shared.cli_invoke'):
            await invoke_with_cap_retry(
                gate, 'task', prompt='hi', cap_wait_sanity_secs=None, invoke_fn=invoke_fn, clock=clock,
            )

        lines = [msg for msg in caplog.messages if '"event"' in msg and 'cap_wait' in msg]
        assert len(lines) == 2, (
            f'Expected 2 cap_wait logs (first at t=0, second after t=700), '
            f'got {len(lines)}: {lines}'
        )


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
        make_gate_mock's default double serves a success, so the spy runs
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

    async def test_claude_default_shape_unchanged_and_no_backend_kwarg(self, tmp_path, monkeypatch):
        """Default invoke_claude_agent path: it runs, and receives no `backend` kwarg.

        Locks out the naive unconditional-forward fix: invoke_claude_agent
        has no `backend` parameter, so passing it would raise TypeError in
        production — breaking the fused-memory reconciliation/curator caller,
        which always dispatches through this default (no invoke_fn) path.
        The REAL invoke_claude_agent runs here over a RecordingRunner (the
        CliRunner seam), so a forwarded backend= fails the call before any
        spawn, and the spawn carries the caller's prompt shape.
        """
        pin_claude_binary(monkeypatch, tmp_path)
        runner = RecordingRunner(canned_claude_result())
        got = await invoke_with_cap_retry(
            None,  # no gate → fast path
            'lbl',
            prompt='hi',
            system_prompt='sp',
            cwd=tmp_path,
            model='opus',
            runner=runner,
        )

        assert got.success is True
        [spawn] = runner.calls
        assert spawn.cwd == tmp_path
        assert spawn.cmd[spawn.cmd.index('--model') + 1] == 'opus'
        assert spawn.kw['stdin_data'] == b'hi'

    async def test_claude_default_shape_unchanged_and_no_backend_kwarg_with_gate(
        self, tmp_path, monkeypatch,
    ):
        """Gated-path variant: invoke_claude_agent still gets no `backend` kwarg.

        The forwarding guard (``if invoke_fn is not None:`` followed by
        ``invoke_kwargs.setdefault('backend', backend)``) sits once, before
        the no-gate/gate branch, so it should cover both dispatch sites. This
        confirms the gated cap-retry call site — not just the no-gate fast
        path — actually honors it, and pins the gated call shape (the leased
        slot's token reaches the child as its credential) so a future change
        can't silently smuggle `backend` in alongside it.
        """
        pin_claude_binary(monkeypatch, tmp_path)
        gate = make_gate_mock(account_count=1)
        runner = RecordingRunner(canned_claude_result())
        got = await invoke_with_cap_retry(
            gate,
            'lbl',
            prompt='hi',
            system_prompt='sp',
            cwd=tmp_path,
            model='opus',
            runner=runner,
        )

        assert got.success is True
        [spawn] = runner.calls
        assert spawn.cwd == tmp_path
        assert spawn.cmd[spawn.cmd.index('--model') + 1] == 'opus'
        assert spawn.env['CLAUDE_CODE_OAUTH_TOKEN'] == 'tok'
