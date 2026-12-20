"""The counted retry loop for transient upstream failures, and its classifier.

No clock and no network: ``sleep`` is a recording fake, and every SDK
exception is built over an in-memory ``httpx.Response``.
"""
from __future__ import annotations

import asyncio

import anthropic
import httpx
import openai
import pytest

from fused_memory.llm.transient_retry import (
    Attempted,
    call_with_retries,
    transient_upstream_delay,
)


class _Scripted:
    """An ``attempt`` that raises each scripted exception in turn, then returns."""

    def __init__(self, *outcomes: BaseException | str) -> None:
        self._outcomes = list(outcomes)
        self.calls = 0
        self.raised: list[BaseException] = []

    async def __call__(self) -> str:
        self.calls += 1
        outcome = self._outcomes.pop(0)
        if isinstance(outcome, BaseException):
            self.raised.append(outcome)
            raise outcome
        return outcome


class _RecordingSleep:
    def __init__(self) -> None:
        self.waits: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.waits.append(seconds)


class _RecordingDelay:
    def __init__(self, *delays: float | None) -> None:
        self._delays = list(delays)
        self.calls: list[tuple[BaseException, int]] = []

    def __call__(self, exc: BaseException, failed_attempts: int) -> float | None:
        self.calls.append((exc, failed_attempts))
        return self._delays.pop(0)


class TestCallWithRetries:
    @pytest.mark.asyncio
    async def test_a_first_success_is_one_attempt_with_no_wait(self) -> None:
        attempt, sleep, delay = _Scripted('ok'), _RecordingSleep(), _RecordingDelay()

        result = await call_with_retries(
            attempt, max_attempts=3, retry_delay=delay, sleep=sleep,
        )

        assert result == Attempted(value='ok', attempts=1, failures=())
        assert sleep.waits == []
        assert delay.calls == []

    @pytest.mark.asyncio
    async def test_two_failures_then_success_counts_three_attempts(self) -> None:
        first, second = ConnectionResetError('a'), KeyError('b')
        attempt = _Scripted(first, second, 'ok')
        sleep, delay = _RecordingSleep(), _RecordingDelay(0.25, 0.75)

        result = await call_with_retries(
            attempt, max_attempts=3, retry_delay=delay, sleep=sleep,
        )

        assert result == Attempted(
            value='ok', attempts=3, failures=('ConnectionResetError', 'KeyError'),
        )
        assert delay.calls == [(first, 1), (second, 2)]
        assert sleep.waits == [0.25, 0.75]

    @pytest.mark.asyncio
    async def test_exhausting_the_attempts_reraises_the_last_exception_itself(self) -> None:
        attempt = _Scripted(
            ConnectionResetError('a'), KeyError('b'), RuntimeError('c'), 'unreached',
        )
        sleep, delay = _RecordingSleep(), _RecordingDelay(0.0, 0.0, 0.0)

        with pytest.raises(RuntimeError) as caught:
            await call_with_retries(
                attempt, max_attempts=3, retry_delay=delay, sleep=sleep,
            )

        assert attempt.calls == 3
        assert len(sleep.waits) == 2
        assert caught.value is attempt.raised[-1]
        (note,) = caught.value.__notes__
        assert '3 attempts' in note
        for name in ('ConnectionResetError', 'KeyError', 'RuntimeError'):
            assert name in note

    @pytest.mark.asyncio
    async def test_a_non_transient_failure_is_raised_after_one_attempt(self) -> None:
        attempt = _Scripted(ValueError('bad'), 'unreached')
        sleep, delay = _RecordingSleep(), _RecordingDelay(None)

        with pytest.raises(ValueError) as caught:
            await call_with_retries(
                attempt, max_attempts=3, retry_delay=delay, sleep=sleep,
            )

        assert attempt.calls == 1
        assert sleep.waits == []
        assert caught.value is attempt.raised[0]
        (note,) = caught.value.__notes__
        assert '1 attempt' in note
        assert 'ValueError' in note

    @pytest.mark.asyncio
    async def test_cancellation_propagates_at_once(self) -> None:
        attempt = _Scripted(asyncio.CancelledError(), 'unreached')
        sleep, delay = _RecordingSleep(), _RecordingDelay(0.0)

        with pytest.raises(asyncio.CancelledError):
            await call_with_retries(
                attempt, max_attempts=3, retry_delay=delay, sleep=sleep,
            )

        assert attempt.calls == 1
        assert delay.calls == []
        assert sleep.waits == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize('bad', [0, True])
    async def test_a_non_positive_or_bool_attempt_count_is_refused(self, bad: int) -> None:
        attempt = _Scripted('unreached')

        with pytest.raises(ValueError, match=repr(bad)):
            await call_with_retries(
                attempt, max_attempts=bad,
                retry_delay=_RecordingDelay(), sleep=_RecordingSleep(),
            )

        assert attempt.calls == 0


_REQUEST = httpx.Request('POST', 'http://h/v1/responses')


def _response(
    status: int, headers: dict[str, str] | None = None, body: object = None,
) -> httpx.Response:
    return httpx.Response(
        status, headers=headers or {}, json=body if body is not None else {}, request=_REQUEST,
    )


def _openai(
    status: int, headers: dict[str, str] | None = None, body: object = None,
) -> openai.APIStatusError:
    error_class = {
        429: openai.RateLimitError, 500: openai.InternalServerError,
        502: openai.InternalServerError, 503: openai.InternalServerError,
    }.get(status, openai.APIStatusError)
    return error_class(
        f'status {status}', response=_response(status, headers, body), body=body,
    )


def _anthropic(status: int, headers: dict[str, str] | None = None) -> anthropic.APIStatusError:
    error_class = (
        anthropic.InternalServerError if status == 500 else anthropic.APIStatusError
    )
    return error_class(f'status {status}', response=_response(status, headers), body=None)


def _delay(exc: BaseException, failed_attempts: int = 1) -> float | None:
    return transient_upstream_delay(exc, failed_attempts, base_delay_seconds=0.5)


class TestTransientUpstreamDelay:
    @pytest.mark.parametrize(('failed', 'expected'), [(1, 0.5), (2, 1.0), (3, 2.0)])
    def test_a_bare_503_backs_off_exponentially(self, failed: int, expected: float) -> None:
        assert _delay(_openai(503), failed) == expected

    @pytest.mark.parametrize(
        'exc', [_anthropic(529), _anthropic(500), _openai(502)],
        ids=['anthropic-529-overloaded', 'anthropic-500', 'openai-502'],
    )
    def test_every_5xx_backs_off_the_same_way(self, exc: BaseException) -> None:
        assert [_delay(exc, n) for n in (1, 2, 3)] == [0.5, 1.0, 2.0]

    def test_a_5xx_waits_as_long_as_its_retry_after_names(self) -> None:
        assert _delay(_openai(502, {'retry-after': '1.5'}), 3) == 1.5

    def test_retry_after_ms_is_read_in_milliseconds_and_wins(self) -> None:
        assert _delay(_openai(503, {'retry-after-ms': '250'})) == 0.25
        both = {'retry-after-ms': '250', 'retry-after': '9'}
        assert _delay(_openai(503, both)) == 0.25

    def test_a_429_without_retry_after_is_not_retried(self) -> None:
        assert _delay(_openai(429)) is None

    def test_a_429_naming_its_retry_after_is_retried_after_it(self) -> None:
        assert _delay(_openai(429, {'retry-after': '2'})) == 2.0

    @pytest.mark.parametrize('code', ['insufficient_quota', 'usage_limit_reached'])
    def test_billing_exhaustion_is_never_retried(self, code: str) -> None:
        body = {'error': {'code': code, 'message': 'used up'}}
        assert _delay(_openai(429, {'retry-after': '1'}, body)) is None

    def test_an_upstream_that_says_do_not_retry_is_not_retried(self) -> None:
        assert _delay(_openai(503, {'x-should-retry': 'false'})) is None

    @pytest.mark.parametrize('status', [400, 401, 404, 422])
    def test_other_4xx_are_not_retried(self, status: int) -> None:
        assert _delay(_openai(status, {'retry-after': '1'})) is None

    @pytest.mark.parametrize(
        'exc',
        [
            TimeoutError(),
            openai.APITimeoutError(request=_REQUEST),
            openai.APIConnectionError(request=_REQUEST),
            ValueError('not an upstream answer'),
        ],
        ids=['TimeoutError', 'APITimeoutError', 'APIConnectionError', 'ValueError'],
    )
    def test_anything_but_an_upstream_answer_is_not_retried(self, exc: BaseException) -> None:
        assert _delay(exc) is None

    @pytest.mark.parametrize(
        'value', ['Wed, 21 Oct 2026 07:28:00 GMT', 'soon', '-3', 'nan', 'inf'],
    )
    def test_an_unusable_retry_after_is_treated_as_absent(self, value: str) -> None:
        assert _delay(_openai(503, {'retry-after': value}), 2) == 1.0
        assert _delay(_openai(429, {'retry-after': value})) is None
