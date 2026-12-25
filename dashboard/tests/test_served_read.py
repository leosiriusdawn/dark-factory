"""One served read: a cached, single-flight, bounded-wait read that keeps its last good value.

Each ServedRead is built over a TTLCache on a FakeClock, so a test makes its
TTL pass with ``clock.advance(TTL)`` rather than by reading the host clock.
"""

from __future__ import annotations

import asyncio
import logging
import threading
from collections.abc import Awaitable, Callable, Hashable
from datetime import UTC, datetime, timedelta
from typing import TypeVar

import pytest
from shared.testing_fake_clock import FakeClock

from dashboard.data import served_read
from dashboard.data.datum import Datum, DatumState, unknown_datum
from dashboard.data.served_read import PassThroughCache, ServedRead, wait_shielded
from dashboard.data.ttl_cache import CachePolicy, TTLCache

T0 = datetime(2026, 11, 5, 9, 0, tzinfo=UTC)
BOUND = 30
TTL = 60.0

K = TypeVar('K', bound=Hashable)


class Reads:
    """A read the test scripts: each call answers the next scripted Datum, optionally held."""

    def __init__(self, *answers: Datum[int]) -> None:
        self.answers = list(answers)
        self.calls = 0
        self.release: asyncio.Event | None = None

    def hold(self) -> asyncio.Event:
        self.release = asyncio.Event()
        return self.release

    async def __call__(self) -> Datum[int]:
        self.calls += 1
        answer = self.answers.pop(0)
        if self.release is not None:
            await self.release.wait()
        return answer


def fresh(value: int, as_of: datetime = T0) -> Datum[int]:
    return Datum(value, as_of, DatumState.FRESH, None, BOUND)


def failed(reason: str) -> Datum[int]:
    return unknown_datum(reason, BOUND)


def make(clock: FakeClock | None = None) -> ServedRead[str, int]:
    return ServedRead(TTLCache(CachePolicy(ttl_seconds=TTL, clock=clock or FakeClock())))


def _itself(key: Hashable) -> Hashable:
    return key


async def serve(
    served: ServedRead[K, int],
    key: K,
    read: Callable[[], Awaitable[Datum[int]]],
    *,
    now: datetime,
    wait_seconds: float | None = None,
    last_good_slot: Callable[[K], Hashable] = _itself,
) -> Datum[int]:
    """*served*'s serve of *key* under this module's freshness bound."""
    return await served.serve(
        key, read, now=now, freshness_bound_seconds=BOUND, wait_seconds=wait_seconds,
        last_good_slot=last_good_slot,
    )


async def test_a_fresh_read_is_served_as_of_its_own_measurement_and_cached_inside_its_ttl():
    served = make()
    read = Reads(fresh(1, as_of=T0 - timedelta(seconds=2)))

    first = await serve(served, 'root', read, now=T0)
    second = await serve(served, 'root', read, now=T0 + timedelta(seconds=1))

    assert first == fresh(1, as_of=T0 - timedelta(seconds=2))
    assert second == first
    assert read.calls == 1


async def test_concurrent_cold_serves_of_one_key_share_one_read():
    served = make()
    read = Reads(fresh(1), fresh(2))
    release = read.hold()

    pending = asyncio.gather(
        serve(served, 'root', read, now=T0), serve(served, 'root', read, now=T0),
    )
    await asyncio.sleep(0.01)
    release.set()

    assert await pending == [fresh(1), fresh(1)]
    assert read.calls == 1


async def test_a_failed_read_before_any_success_is_unknown_with_the_reads_own_reason():
    served = make()

    datum = await serve(served, 'root', Reads(failed('substrate offline')), now=T0)

    assert datum == unknown_datum('substrate offline', BOUND)


async def test_a_failed_read_after_a_success_serves_the_last_good_value_stale_with_its_reason(
    fake_clock,
):
    served = make(fake_clock)
    read = Reads(fresh(1), failed('substrate offline'))
    await serve(served, 'root', read, now=T0)
    fake_clock.advance(TTL)

    datum = await serve(served, 'root', read, now=T0 + timedelta(seconds=5))

    assert datum == Datum(1, T0, DatumState.STALE, 'substrate offline', BOUND)
    assert read.calls == 2


async def test_a_lower_bound_read_is_served_and_kept_as_the_last_good_value(fake_clock):
    served = make(fake_clock)
    partial = Datum(4, T0, DatumState.LOWER_BOUND, 'one table missing', BOUND)
    read = Reads(partial, failed('substrate offline'))

    assert await serve(served, 'root', read, now=T0) == partial
    fake_clock.advance(TTL)
    later = await serve(served, 'root', read, now=T0 + timedelta(seconds=5))

    assert later == Datum(4, T0, DatumState.STALE, 'substrate offline', BOUND)


async def test_a_read_slower_than_the_wait_is_unknown_before_any_success_and_lands_for_the_next_serve():
    served = make()
    read = Reads(fresh(1))
    release = read.hold()

    waited = await serve(served, 'root', read, now=T0, wait_seconds=0.05)
    release.set()
    landed = await serve(served, 'root', read, now=T0 + timedelta(seconds=1))

    assert waited.state is DatumState.UNKNOWN
    assert waited.value is None
    assert 'in flight' in (waited.reason or '')
    assert '0.05' in (waited.reason or '')
    assert landed == fresh(1)
    assert read.calls == 1


async def test_a_read_slower_than_the_wait_serves_the_last_good_value_stale_naming_the_wait(
    fake_clock,
):
    served = make(fake_clock)
    read = Reads(fresh(1), fresh(2, as_of=T0 + timedelta(seconds=5)))
    await serve(served, 'root', read, now=T0)
    fake_clock.advance(TTL)
    release = read.hold()

    waited = await serve(served, 'root', read, now=T0 + timedelta(seconds=5), wait_seconds=0.05)
    release.set()
    landed = await serve(served, 'root', read, now=T0 + timedelta(seconds=6))

    assert (waited.value, waited.as_of, waited.state) == (1, T0, DatumState.STALE)
    assert 'in flight' in (waited.reason or '') and '0.05' in (waited.reason or '')
    assert landed == fresh(2, as_of=T0 + timedelta(seconds=5))
    assert read.calls == 2


async def test_a_cached_value_past_its_bound_at_the_serving_instant_is_served_stale():
    served = make()
    read = Reads(fresh(1))
    await serve(served, 'root', read, now=T0)

    datum = await serve(served, 'root', read, now=T0 + timedelta(seconds=BOUND + 1))

    assert (datum.value, datum.as_of, datum.state) == (1, T0, DatumState.STALE)
    assert datum.reason
    assert read.calls == 1


async def test_clear_forgets_both_the_cached_value_and_the_last_good_value():
    served = make()
    read = Reads(fresh(1), failed('substrate offline'))
    await serve(served, 'root', read, now=T0)

    served.clear()
    datum = await serve(served, 'root', read, now=T0 + timedelta(seconds=1))

    assert datum == unknown_datum('substrate offline', BOUND)
    assert read.calls == 2


async def test_keys_are_served_independently():
    served = make()
    await serve(served, 'a', Reads(fresh(1)), now=T0)

    other = await serve(served, 'b', Reads(failed('b is down')), now=T0)
    same = await serve(served, 'a', Reads(failed('never asked')), now=T0)

    assert other == unknown_datum('b is down', BOUND)
    assert same == fresh(1)


async def test_over_the_pass_through_cache_every_serve_reads_and_a_failure_still_falls_back():
    served: ServedRead[str, int] = ServedRead(PassThroughCache())
    read = Reads(fresh(1), fresh(2), failed('substrate offline'))

    assert await serve(served, 'root', read, now=T0) == fresh(1)
    assert await serve(served, 'root', read, now=T0) == fresh(2)
    assert read.calls == 2, 'the pass-through caches nothing: every serve reads'

    datum = await serve(served, 'root', read, now=T0 + timedelta(seconds=5))

    assert datum == Datum(2, T0, DatumState.STALE, 'substrate offline', BOUND), (
        "the last good value is the served read's own, whatever cache it reads through"
    )
    assert read.calls == 3


def make_by_root(clock: FakeClock | None = None) -> ServedRead[tuple[str, int], int]:
    return ServedRead(TTLCache(CachePolicy(ttl_seconds=TTL, clock=clock or FakeClock())))


def by_root(key: tuple[str, int]) -> Hashable:
    return key[0]


async def test_a_key_with_no_success_of_its_own_falls_back_to_its_slots_last_good_value():
    served = make_by_root()
    await serve(served, ('root', 1), Reads(fresh(1)), now=T0, last_good_slot=by_root)

    datum = await serve(
        served, ('root', 2), Reads(failed('substrate offline')), now=T0, last_good_slot=by_root,
    )

    assert datum == Datum(1, T0, DatumState.STALE, 'substrate offline', BOUND)


async def test_a_slot_keeps_only_its_latest_success_however_many_keys_share_it(fake_clock):
    served = make_by_root(fake_clock)
    for n in range(1, 6):
        await serve(
            served, ('root', n), Reads(fresh(n, as_of=T0 + timedelta(seconds=n))), now=T0,
            last_good_slot=by_root,
        )
    fake_clock.advance(TTL)

    datum = await serve(
        served, ('root', 1), Reads(failed('substrate offline')), now=T0, last_good_slot=by_root,
    )

    assert (datum.value, datum.state) == (5, DatumState.STALE)


async def test_slots_are_kept_apart():
    served = make_by_root()
    await serve(served, ('a', 1), Reads(fresh(1)), now=T0, last_good_slot=by_root)

    datum = await serve(
        served, ('b', 1), Reads(failed('b is down')), now=T0, last_good_slot=by_root,
    )

    assert datum == unknown_datum('b is down', BOUND)


class _PastTheGuard(BaseException):
    """Escapes a read's ``Exception`` guard, as a bug inside the cache itself would."""


async def _record_raising(
    caplog: pytest.LogCaptureFixture, kind: type[BaseException],
) -> logging.LogRecord | None:
    for _ in range(200):
        found = [
            record for record in caplog.records
            if record.exc_info is not None and isinstance(record.exc_info[1], kind)
        ]
        if found:
            return found[0]
        await asyncio.sleep(0.01)
    return None


async def test_work_inside_its_wait_answers_with_its_own_outcome():
    async def answers() -> int:
        return 7

    async def raises() -> int:
        raise ValueError('its own failure')

    assert await wait_shielded(answers(), 1.0, what='the answer') == 7
    with pytest.raises(ValueError, match='its own failure'):
        await wait_shielded(raises(), 1.0, what='the failure')


async def test_work_that_outlives_its_wait_runs_on_and_a_late_failure_is_logged_as_a_bug(caplog):
    release = asyncio.Event()

    async def walk() -> int:
        await release.wait()
        raise RuntimeError('walk bug')

    with caplog.at_level(logging.WARNING, logger=served_read.__name__):
        with pytest.raises(TimeoutError):
            await wait_shielded(walk(), 0.01, what='the test walk')
        release.set()
        record = await _record_raising(caplog, RuntimeError)

    assert record is not None
    assert 'the test walk' in record.getMessage()
    assert 'BUG' in record.getMessage()


async def test_work_that_outlives_its_wait_and_then_answers_logs_nothing(caplog):
    release = asyncio.Event()
    landed = asyncio.Event()

    async def walk() -> int:
        await release.wait()
        landed.set()
        return 7

    with caplog.at_level(logging.WARNING, logger=served_read.__name__):
        with pytest.raises(TimeoutError):
            await wait_shielded(walk(), 0.01, what='the test walk')
        release.set()
        await landed.wait()
        await asyncio.sleep(0.01)

    assert not [record for record in caplog.records if record.name == served_read.__name__]


async def test_a_wait_its_work_outlives_is_counted_and_joining_lands_the_work():
    release = asyncio.Event()
    landed: list[int] = []

    async def walk() -> int:
        await release.wait()
        landed.append(7)
        return 7

    before = served_read.unanswered_wait_count()
    with pytest.raises(TimeoutError):
        await wait_shielded(walk(), 0.01, what='the test walk')

    assert served_read.unanswered_wait_count() == before + 1
    release.set()
    assert await served_read.join_outlived_waits() == ('the test walk',)
    assert landed == [7]


async def test_a_join_names_the_work_it_waits_on_before_it_waits(caplog):
    release = asyncio.Event()

    async def walk() -> int:
        await release.wait()
        return 7

    with pytest.raises(TimeoutError):
        await wait_shielded(walk(), 0.01, what='the test walk')
    with caplog.at_level(logging.WARNING, logger=served_read.__name__):
        join = asyncio.ensure_future(served_read.join_outlived_waits())
        await asyncio.sleep(0)
        named = [record.getMessage() for record in caplog.records if record.name == served_read.__name__]
        release.set()
        await join

    assert len(named) == 1
    assert 'the test walk' in named[0]


async def test_a_caller_that_stops_waiting_before_its_work_ends_is_counted_and_the_work_lands():
    entered = asyncio.Event()
    release = asyncio.Event()
    landed: list[int] = []

    async def held() -> int:
        entered.set()
        await release.wait()
        landed.append(7)
        return 7

    before = served_read.unanswered_wait_count()
    caller = asyncio.ensure_future(wait_shielded(held(), None, what='the held read'))
    await entered.wait()
    caller.cancel()
    with pytest.raises(asyncio.CancelledError):
        await caller

    assert served_read.unanswered_wait_count() == before + 1
    release.set()
    assert await served_read.join_outlived_waits() == ('the held read',)
    assert landed == [7]


async def test_a_join_leaves_work_another_loop_outlived_to_that_loop():
    outlived = threading.Event()
    joined = threading.Event()

    async def outlive_on_its_own_loop() -> None:
        with pytest.raises(TimeoutError):
            await wait_shielded(asyncio.Event().wait(), 0.01, what='the other loop read')
        outlived.set()
        await asyncio.to_thread(joined.wait)

    other = threading.Thread(target=asyncio.run, args=(outlive_on_its_own_loop(),))
    other.start()
    try:
        await asyncio.to_thread(outlived.wait)
        assert await served_read.join_outlived_waits() == ()
    finally:
        joined.set()
        await asyncio.to_thread(other.join)


async def test_work_inside_its_wait_is_not_counted():
    async def answers() -> int:
        return 7

    before = served_read.unanswered_wait_count()

    assert await wait_shielded(answers(), 1.0, what='the answer') == 7
    assert served_read.unanswered_wait_count() == before
    assert await served_read.join_outlived_waits() == ()


async def test_a_wait_whose_deadline_expires_as_its_work_ends_is_counted():
    async def answers() -> int:
        return 7

    before = served_read.unanswered_wait_count()
    with pytest.raises(TimeoutError):
        await wait_shielded(answers(), 0, what='the answer')

    assert served_read.unanswered_wait_count() == before + 1


async def test_work_that_raises_timeout_error_inside_its_wait_is_not_counted():
    async def times_out() -> int:
        raise TimeoutError('its own timeout')

    before = served_read.unanswered_wait_count()
    with pytest.raises(TimeoutError, match='its own timeout'):
        await wait_shielded(times_out(), 1.0, what='the walk')

    assert served_read.unanswered_wait_count() == before


async def test_a_served_read_that_fails_after_its_wait_is_logged_as_a_bug_naming_its_key(caplog):
    served = make()
    release = asyncio.Event()

    async def read() -> Datum[int]:
        await release.wait()
        raise _PastTheGuard('cache bug')

    with caplog.at_level(logging.WARNING, logger=served_read.__name__):
        waited = await serve(served, 'root', read, now=T0, wait_seconds=0.01)
        release.set()
        record = await _record_raising(caplog, _PastTheGuard)

    assert waited.state is DatumState.UNKNOWN
    assert record is not None
    assert "'root'" in record.getMessage()
    assert 'BUG' in record.getMessage()
