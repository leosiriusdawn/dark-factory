"""A :class:`~shared.cli_invoke.RetryClock` on fake time, for the retry-loop suites.

``fake_retry_clock()`` returns a ``(FakeClock, RetryClock)`` pair: pass the
``RetryClock`` as ``invoke_with_cap_retry(clock=...)`` and read waits and
readings off the ``FakeClock``.  It is the one place a ``FakeClock`` is mapped
onto the loop's clock, so a field ``RetryClock`` gains is added here once.

It sits above the loop (it imports ``shared.cli_invoke``), which is why it is
not part of ``shared/src/shared/testing_fake_clock.py``: that module is a
pure-stdlib leaf below everything.
"""

from __future__ import annotations

from shared.cli_invoke import RetryClock
from shared.testing_fake_clock import FakeClock

__all__ = ['fake_retry_clock']


def fake_retry_clock(start: float = 0.0) -> tuple[FakeClock, RetryClock]:
    """A ``FakeClock`` starting at *start*, and the ``RetryClock`` that reads it."""
    fake = FakeClock(start)
    return fake, RetryClock(monotonic=fake.monotonic, sleep=fake.async_sleep)
