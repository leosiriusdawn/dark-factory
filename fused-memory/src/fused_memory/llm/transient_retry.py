"""Call an awaitable again after a transient failure, counting every attempt.

The caller owns the policy: which failures are transient and how long to wait
before the next attempt. This module owns the counting, and on give-up it
re-raises the last failure itself, annotated with the attempt history.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Generic, TypeVar

T = TypeVar('T')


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
