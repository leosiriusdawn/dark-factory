"""shared.wait_ledger: a cell's wall time divided into waiting, verifying and active time."""

from __future__ import annotations

import asyncio

import pytest

from shared.testing_fake_clock import FakeClock
from shared.wait_ledger import WAIT_KINDS, SpanKind, TimeLedger, bound_ledger, waiting


def _ledger(start: float = 100.0) -> tuple[TimeLedger, FakeClock]:
    clock = FakeClock(start)
    return TimeLedger(clock), clock


def test_the_wait_kinds_are_the_verify_slot_wait_and_the_limit_wait() -> None:
    assert frozenset({SpanKind.VERIFY_SLOT_WAIT, SpanKind.LIMIT_WAIT}) == WAIT_KINDS


def test_elapsed_counts_from_construction() -> None:
    ledger, clock = _ledger()

    clock.advance(42)

    assert (ledger.elapsed(), ledger.waited(), ledger.active()) == (42, 0, 42)


@pytest.mark.parametrize('kind', sorted(WAIT_KINDS))
def test_a_wait_span_pauses_active_time(kind: SpanKind) -> None:
    ledger, clock = _ledger()
    clock.advance(10)

    with ledger.span(kind):
        clock.advance(30)
    clock.advance(5)

    assert (ledger.elapsed(), ledger.waited(), ledger.active()) == (45, 30, 15)


@pytest.mark.parametrize(
    'outer, inner',
    [
        (SpanKind.LIMIT_WAIT, SpanKind.LIMIT_WAIT),
        (SpanKind.VERIFY_SLOT_WAIT, SpanKind.LIMIT_WAIT),
        (SpanKind.LIMIT_WAIT, SpanKind.VERIFY_SLOT_WAIT),
    ],
)
def test_overlapping_wait_spans_count_once(outer: SpanKind, inner: SpanKind) -> None:
    ledger, clock = _ledger()

    with ledger.span(outer):
        clock.advance(10)
        with ledger.span(inner):
            clock.advance(20)
        clock.advance(10)

    assert (ledger.waited(), ledger.active()) == (40, 0)


def test_interleaved_wait_spans_count_their_union_once() -> None:
    ledger, clock = _ledger()
    first = ledger.span(SpanKind.VERIFY_SLOT_WAIT)
    second = ledger.span(SpanKind.LIMIT_WAIT)

    first.__enter__()
    clock.advance(10)
    second.__enter__()
    clock.advance(10)
    first.__exit__(None, None, None)
    clock.advance(10)
    second.__exit__(None, None, None)
    clock.advance(7)

    assert (ledger.elapsed(), ledger.waited(), ledger.active()) == (37, 30, 7)


def test_an_open_wait_span_counts_up_to_now() -> None:
    ledger, clock = _ledger()

    with ledger.span(SpanKind.LIMIT_WAIT):
        clock.advance(25)
        assert (ledger.waited(), ledger.active()) == (25, 0)
        clock.advance(5)
        assert ledger.waited() == 30


def test_a_verify_span_is_measured_and_never_pauses_active_time() -> None:
    ledger, clock = _ledger()

    with ledger.span(SpanKind.VERIFY):
        clock.advance(20)
        assert ledger.verifying() == 20
    clock.advance(5)
    with ledger.span(SpanKind.VERIFY), ledger.span(SpanKind.VERIFY):
        clock.advance(3)

    assert (ledger.verifying(), ledger.waited(), ledger.active()) == (23, 0, 28)


def test_a_wait_inside_a_verify_is_both_waited_and_verifying() -> None:
    ledger, clock = _ledger()

    with ledger.span(SpanKind.VERIFY):
        with ledger.span(SpanKind.VERIFY_SLOT_WAIT):
            clock.advance(15)
        clock.advance(4)

    assert (ledger.verifying(), ledger.waited(), ledger.active()) == (19, 15, 4)


def test_a_span_that_raises_still_closes() -> None:
    ledger, clock = _ledger()

    with pytest.raises(RuntimeError), ledger.span(SpanKind.LIMIT_WAIT):
        clock.advance(8)
        raise RuntimeError('boom')
    clock.advance(2)

    assert (ledger.waited(), ledger.active()) == (8, 2)


def test_waiting_records_on_the_bound_ledger() -> None:
    ledger, clock = _ledger()

    with bound_ledger(ledger), waiting(SpanKind.VERIFY_SLOT_WAIT):
        clock.advance(12)

    assert ledger.waited() == 12


def test_waiting_with_no_bound_ledger_records_nothing_and_does_not_raise() -> None:
    ledger, clock = _ledger()

    with waiting(SpanKind.LIMIT_WAIT):
        clock.advance(12)

    assert (ledger.waited(), ledger.active()) == (0, 12)


def test_waiting_refuses_a_kind_that_is_not_a_wait() -> None:
    ledger, _ = _ledger()

    with pytest.raises(ValueError, match='verify'), bound_ledger(ledger), waiting(SpanKind.VERIFY):
        pass


def test_a_binding_ends_with_its_block() -> None:
    ledger, clock = _ledger()

    with bound_ledger(ledger):
        pass
    with waiting(SpanKind.LIMIT_WAIT):
        clock.advance(9)

    assert ledger.waited() == 0


def test_a_nested_binding_records_on_the_outer_ledger_too_and_then_restores_it() -> None:
    outer, clock = _ledger()
    inner = TimeLedger(clock)

    with bound_ledger(outer):
        with bound_ledger(inner), waiting(SpanKind.LIMIT_WAIT):
            clock.advance(4)
        with waiting(SpanKind.LIMIT_WAIT):
            clock.advance(6)

    assert (outer.waited(), inner.waited()) == (10, 4)


async def test_a_bound_ledger_reaches_tasks_created_inside_the_binding_only() -> None:
    ledger, clock = _ledger()
    go = asyncio.Event()

    async def wait_for(seconds: float) -> None:
        await go.wait()
        with waiting(SpanKind.LIMIT_WAIT):
            clock.advance(seconds)

    outside = asyncio.create_task(wait_for(7))
    with bound_ledger(ledger):
        inside = asyncio.create_task(wait_for(5))
        go.set()
        await asyncio.gather(inside, outside)

    assert (ledger.elapsed(), ledger.waited()) == (12, 5)
