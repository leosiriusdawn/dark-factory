"""Call an awaitable again after a transient failure, counting every attempt.

Two parts. :func:`call_with_retries` is the counted loop: its caller supplies
the policy as ``retry_delay`` (which failures are transient, and how long to
wait), and on give-up it re-raises the last failure itself, annotated with the
attempt history. :func:`transient_upstream_delay` is one such policy, for an
SDK's upstream HTTP answers: their status, Retry-After and billing exhaustion.
"""

from __future__ import annotations

import asyncio
import math
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Generic, TypeVar

import httpx

from fused_memory.services.provider_billing import classify_billing_exhaustion

T = TypeVar('T')

_RATE_LIMITED = 429
_SERVER_ERROR_FLOOR = 500


@dataclass(frozen=True)
class Attempted(Generic[T]):
    """A value and the attempts it took, the answering one included.

    ``failures`` names the exception type of each failed attempt, in order.
    """

    value: T
    attempts: int
    failures: tuple[str, ...]


async def call_with_retries(
    attempt: Callable[[], Awaitable[T]],
    *,
    max_attempts: int,
    retry_delay: Callable[[BaseException, int], float | None],
    sleep: Callable[[float], Awaitable[object]] = asyncio.sleep,
) -> Attempted[T]:
    """Await *attempt* until it returns, at most *max_attempts* times.

    After failure n, ``retry_delay(exc, n)`` names the wait before the next
    attempt, or None to give up. Only ``Exception`` is retried; a
    BaseException such as cancellation propagates at once.
    """
    if isinstance(max_attempts, bool) or not isinstance(max_attempts, int) or max_attempts < 1:
        raise ValueError(f'max_attempts must be a positive int, got {max_attempts!r}')
    failures: list[str] = []
    while True:
        try:
            value = await attempt()
        except Exception as exc:
            failures.append(type(exc).__name__)
            failed = len(failures)
            delay = None if failed == max_attempts else retry_delay(exc, failed)
            if delay is None:
                exc.add_note(_give_up_note(failures))
                raise
            await sleep(delay)
            continue
        return Attempted(value=value, attempts=len(failures) + 1, failures=tuple(failures))


def _give_up_note(failures: list[str]) -> str:
    count = len(failures)
    noun = 'attempt' if count == 1 else 'attempts'
    return f'gave up after {count} {noun}: {", ".join(failures)}'


def transient_upstream_delay(
    exc: BaseException, failed_attempts: int, *, base_delay_seconds: float,
) -> float | None:
    """The wait before retrying after *exc*, or None when it is not transient.

    A transient answer is an upstream 5xx, or a 429 naming its Retry-After.
    The upstream's own Retry-After wins; a 5xx without one backs off
    ``base_delay_seconds * 2 ** (failed_attempts - 1)``. Billing exhaustion,
    ``x-should-retry: false``, other statuses and non-HTTP failures (timeouts,
    connection errors) are never retried.
    """
    if classify_billing_exhaustion(exc) is not None:
        return None
    response = getattr(exc, 'response', None)
    if not isinstance(response, httpx.Response):
        return None
    if response.headers.get('x-should-retry', '').strip().lower() == 'false':
        return None
    named_wait = _retry_after_seconds(response.headers)
    if response.status_code >= _SERVER_ERROR_FLOOR:
        if named_wait is not None:
            return named_wait
        return base_delay_seconds * 2 ** (failed_attempts - 1)
    if response.status_code == _RATE_LIMITED:
        return named_wait
    return None


def _retry_after_seconds(headers: httpx.Headers) -> float | None:
    """The upstream's own wait in seconds; an HTTP-date is not honoured."""
    for name, scale in (('retry-after-ms', 1000.0), ('retry-after', 1.0)):
        seconds = _non_negative_finite(headers.get(name))
        if seconds is not None:
            return seconds / scale
    return None


def _non_negative_finite(text: str | None) -> float | None:
    if text is None:
        return None
    try:
        value = float(text)
    except ValueError:
        return None
    return value if math.isfinite(value) and value >= 0 else None
