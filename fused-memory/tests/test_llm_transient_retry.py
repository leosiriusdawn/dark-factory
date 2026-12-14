"""The counted retry loop for transient upstream failures, and its classifier.

No clock and no network: ``sleep`` is a recording fake, and every SDK
exception is built over an in-memory ``httpx.Response``.
"""
from __future__ import annotations

import asyncio

import pytest

from fused_memory.llm.transient_retry import Attempted, call_with_retries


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
