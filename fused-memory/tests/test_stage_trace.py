"""Tests for fused_memory.utils.stage_trace: naming which stage of a call is in flight."""
from __future__ import annotations

import asyncio

import pytest

from fused_memory.utils.stage_trace import StageTrace, mark_stage, stage_trace


def scripted_clock(*readings: float):
    """A clock that answers *readings* in order, one per call."""
    remaining = list(readings)

    def clock() -> float:
        return remaining.pop(0)

    return clock


def test_mark_stage_outside_a_trace_does_nothing():
    with mark_stage('anything'):
        pass


def test_nested_marks_report_the_innermost_stage_and_record_exact_durations():
    trace = StageTrace(clock=scripted_clock(10.0, 11.0, 13.5, 20.0))
    with stage_trace(trace):
        assert trace.in_flight() is None
        with mark_stage('outer'):
            assert trace.in_flight() == ('outer', 10.0)
            with mark_stage('inner'):
                assert trace.in_flight() == ('inner', 11.0)
            assert trace.in_flight() == ('outer', 10.0)
            assert trace.completed() == (('inner', 2.5),)
        assert trace.in_flight() is None
    assert trace.completed() == (('inner', 2.5), ('outer', 10.0))


def test_a_stage_whose_body_raises_is_recorded_and_the_exception_propagates():
    trace = StageTrace(clock=scripted_clock(1.0, 4.0))
    boom = ValueError('boom')
    with stage_trace(trace), pytest.raises(ValueError) as raised, mark_stage('failing'):
        raise boom
    assert raised.value is boom
    assert trace.completed() == (('failing', 3.0),)
    assert trace.in_flight() is None


def test_marks_after_the_trace_block_exits_are_not_recorded():
    trace = StageTrace(clock=scripted_clock(1.0, 2.0))
    with stage_trace(trace), mark_stage('inside'):
        pass
    with mark_stage('after'):
        pass
    assert trace.completed() == (('inside', 1.0),)


@pytest.mark.asyncio
async def test_a_task_started_inside_the_trace_marks_into_it_across_an_await():
    trace = StageTrace(clock=scripted_clock(5.0, 7.0))

    async def backend_read() -> None:
        await asyncio.sleep(0)
        with mark_stage('task_store.read_row'):
            await asyncio.sleep(0)

    with stage_trace(trace):
        await asyncio.create_task(backend_read())
    assert trace.completed() == (('task_store.read_row', 2.0),)


@pytest.mark.asyncio
async def test_concurrent_stages_under_one_trace_never_report_a_finished_stage_in_flight():
    trace = StageTrace(clock=scripted_clock(1.0, 2.0, 3.0, 4.0))
    b_started = asyncio.Event()
    a_finished = asyncio.Event()
    in_flight_after_a: list[tuple[str, float] | None] = []

    async def stage_a() -> None:
        with mark_stage('a'):
            await b_started.wait()
        a_finished.set()

    async def stage_b() -> None:
        with mark_stage('b'):
            b_started.set()
            await a_finished.wait()
            in_flight_after_a.append(trace.in_flight())

    with stage_trace(trace):
        await asyncio.gather(stage_a(), stage_b())
    assert in_flight_after_a == [('b', 2.0)]
    assert trace.completed() == (('a', 2.0), ('b', 2.0))
