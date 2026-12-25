"""The provider-degradation dispatch throttle: one in-flight probe (task 3327).

PRD plans/server-side-api-error-handling-prd.md decision 10 — throttle, not
halt.  While ``SchedulerCallbacks.api_dispatch_throttle`` answers True the
scheduler admits at most one dispatch at a time, the probe whose ordinary
invocations tell the gate whether the provider recovered.  Tasks already in
flight when the throttle turned on are not the probe and do not count.  Nor
does a probe that ``SchedulerCallbacks.api_deferring_tasks`` lists: it waits
out the outage in a steward deferral and produces no evidence.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Set
from unittest.mock import AsyncMock

import pytest
from _park_test_helpers import make_task
from _scheduler_owner import Schedulers
from _scheduler_owner import schedulers as schedulers

from orchestrator.config import OrchestratorConfig
from orchestrator.scheduler import Scheduler, SchedulerCallbacks

pytestmark = pytest.mark.asyncio

_TASK_IDS = ['1', '2', '3', '4', '5', '6']


class _Throttle:
    """The harness's throttle answer, flipped by the test."""

    def __init__(self) -> None:
        self.on = False

    def __call__(self) -> bool:
        return self.on


def _scheduler(
    schedulers: Schedulers,
    throttle: Callable[[], bool] | None,
    deferring: Callable[[], Set[str]] | None = None,
) -> Scheduler:
    """A started Scheduler with six pending tasks on disjoint modules."""
    callbacks = (
        None
        if throttle is None
        else SchedulerCallbacks(api_dispatch_throttle=throttle, api_deferring_tasks=deferring)
    )
    scheduler = schedulers.own(Scheduler(OrchestratorConfig(), callbacks=callbacks))
    scheduler.finish_startup()
    scheduler.get_tasks = AsyncMock(
        side_effect=lambda *_a, **_k: [
            make_task(tid, 'medium', [f'pkg/mod_{tid}.py']) for tid in _TASK_IDS
        ]
    )
    return scheduler


async def _acquire_id(scheduler: Scheduler) -> str | None:
    assignment = await scheduler.acquire_next()
    return None if assignment is None else assignment.task_id


async def test_unthrottled_dispatch_hands_out_distinct_tasks(schedulers: Schedulers) -> None:
    scheduler = _scheduler(schedulers, _Throttle())
    got = [await _acquire_id(scheduler) for _ in range(3)]
    assert None not in got
    assert len(set(got)) == 3


async def test_a_bare_scheduler_is_never_throttled(schedulers: Schedulers) -> None:
    scheduler = _scheduler(schedulers, None)
    got = [await _acquire_id(scheduler) for _ in range(3)]
    assert None not in got
    assert len(set(got)) == 3


@pytest.mark.parametrize('requeued', [False, True])
async def test_throttled_dispatch_admits_one_probe_at_a_time(
    schedulers: Schedulers, requeued: bool
) -> None:
    throttle = _Throttle()
    throttle.on = True
    scheduler = _scheduler(schedulers, throttle)

    probe = await _acquire_id(scheduler)
    assert probe is not None
    assert await _acquire_id(scheduler) is None, 'the probe is still in flight'
    assert await _acquire_id(scheduler) is None

    scheduler.release(probe, requeued=requeued)

    second = await _acquire_id(scheduler)
    assert second is not None, 'the probe ended, so the next probe is admitted'
    assert await _acquire_id(scheduler) is None


async def test_pre_trip_tasks_are_not_the_probe(schedulers: Schedulers) -> None:
    throttle = _Throttle()
    scheduler = _scheduler(schedulers, throttle)
    pre_trip = [await _acquire_id(scheduler) for _ in range(2)]
    assert None not in pre_trip

    throttle.on = True

    assert await _acquire_id(scheduler) is not None, 'exactly one new dispatch: the probe'
    assert await _acquire_id(scheduler) is None


async def test_a_pre_trip_task_ending_frees_no_probe_slot(schedulers: Schedulers) -> None:
    throttle = _Throttle()
    scheduler = _scheduler(schedulers, throttle)
    pre_trip = await _acquire_id(scheduler)
    assert pre_trip is not None

    throttle.on = True
    assert await _acquire_id(scheduler) is not None
    scheduler.release(pre_trip)

    assert await _acquire_id(scheduler) is None, 'the probe is still in flight'


async def test_closing_the_gate_restores_full_dispatch(schedulers: Schedulers) -> None:
    throttle = _Throttle()
    throttle.on = True
    scheduler = _scheduler(schedulers, throttle)
    assert await _acquire_id(scheduler) is not None
    assert await _acquire_id(scheduler) is None

    throttle.on = False

    got = [await _acquire_id(scheduler) for _ in range(3)]
    assert None not in got


async def test_a_raising_throttle_fails_open(schedulers: Schedulers) -> None:
    """A policy bug must not halt dispatch."""

    def _broken() -> bool:
        raise RuntimeError('policy bug')

    scheduler = _scheduler(schedulers, _broken)
    got = [await _acquire_id(scheduler) for _ in range(3)]
    assert None not in got
    assert len(set(got)) == 3


async def test_a_previous_degradations_probe_is_not_this_ones(schedulers: Schedulers) -> None:
    """A probe from an earlier trip still running when the gate re-trips is pre-trip work."""
    throttle = _Throttle()
    throttle.on = True
    scheduler = _scheduler(schedulers, throttle)
    old_probe = await _acquire_id(scheduler)
    assert old_probe is not None

    throttle.on = False
    assert await _acquire_id(scheduler) is not None
    throttle.on = True

    assert await _acquire_id(scheduler) is not None, 'the re-trip admits its own probe'
    assert await _acquire_id(scheduler) is None


async def test_a_deferring_probe_frees_the_probe_slot(schedulers: Schedulers) -> None:
    """review:3327:b37395cf787b: a probe waiting in a steward deferral is not the probe."""
    throttle = _Throttle()
    throttle.on = True
    deferring: set[str] = set()
    scheduler = _scheduler(schedulers, throttle, lambda: deferring)
    probe = await _acquire_id(scheduler)
    assert probe is not None
    assert await _acquire_id(scheduler) is None

    deferring.add(probe)

    replacement = await _acquire_id(scheduler)
    assert replacement is not None
    assert replacement != probe
    assert await _acquire_id(scheduler) is None, 'the replacement is the one probe'


async def test_a_probe_that_stops_deferring_does_not_take_the_slot_back(
    schedulers: Schedulers,
) -> None:
    throttle = _Throttle()
    throttle.on = True
    deferring: set[str] = set()
    scheduler = _scheduler(schedulers, throttle, lambda: deferring)
    probe = await _acquire_id(scheduler)
    assert probe is not None
    deferring.add(probe)
    replacement = await _acquire_id(scheduler)
    assert replacement is not None

    deferring.clear()  # its steward started at the escape; it is still dispatched

    assert await _acquire_id(scheduler) is None, 'the replacement is still the one probe'
    scheduler.release(replacement)
    assert await _acquire_id(scheduler) is not None, 'the old probe no longer holds the slot'


async def test_a_deferring_task_that_is_not_the_probe_changes_nothing(
    schedulers: Schedulers,
) -> None:
    throttle = _Throttle()
    deferring: set[str] = set()
    scheduler = _scheduler(schedulers, throttle, lambda: deferring)
    pre_trip = await _acquire_id(scheduler)
    assert pre_trip is not None
    throttle.on = True
    assert await _acquire_id(scheduler) is not None, 'the probe'

    deferring.add(pre_trip)

    assert await _acquire_id(scheduler) is None


async def test_a_raising_deferring_query_fails_open(
    schedulers: Schedulers, caplog: pytest.LogCaptureFixture,
) -> None:
    """A policy bug must not halt dispatch, whichever throttle callback raises."""
    throttle = _Throttle()
    throttle.on = True
    broken = False

    def _deferring() -> Set[str]:
        if broken:
            raise RuntimeError('policy bug')
        return set()

    scheduler = _scheduler(schedulers, throttle, _deferring)
    assert await _acquire_id(scheduler) is not None, 'the probe'
    assert await _acquire_id(scheduler) is None

    broken = True
    with caplog.at_level(logging.WARNING, logger='orchestrator.scheduler'):
        assert await _acquire_id(scheduler) is not None, 'unthrottled while the query raises'
    assert any('api_deferring_tasks raised' in r.getMessage() for r in caplog.records)
