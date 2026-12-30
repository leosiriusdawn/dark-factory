"""The triage store's text-free measurements: latency samples and each baseline day's overdue repairs.

Every assertion runs over a real TriageStore file and reads through ``store.measurements``.
"""

import math
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path

import pytest
import pytest_asyncio

from fused_memory.services.triage_measurements import (
    LATENCY_RETENTION,
    LatencyKind,
    LatencySample,
    TriageMeasurements,
)
from fused_memory.services.triage_store import (
    TriageStore,
    TriageStoreUnavailable,
    UnavailableReason,
)

pytestmark = pytest.mark.medium

T0 = datetime(2026, 12, 1, 9, 0, tzinfo=UTC)
FAR = timedelta(days=365)


def _store(data_dir: Path) -> TriageStore:
    return TriageStore.in_data_dir(data_dir, replay_window=timedelta(hours=1))


@pytest_asyncio.fixture
async def store(tmp_path: Path) -> AsyncIterator[TriageStore]:
    opened = _store(tmp_path)
    await opened.open()
    try:
        yield opened
    finally:
        await opened.close()


def _sample(ms: float, minute: float = 0, kind: LatencyKind = LatencyKind.ADD) -> LatencySample:
    return LatencySample(kind=kind, at=T0 + timedelta(minutes=minute), ms=ms)


async def _all(store: TriageStore, kind: LatencyKind = LatencyKind.ADD) -> tuple[float, ...]:
    return await store.measurements.latencies(kind, since=T0 - FAR, before=T0 + FAR)


class TestLatencies:
    @pytest.mark.asyncio
    async def test_a_window_reads_its_own_kind_in_ascending_order(self, store: TriageStore):
        await store.measurements.record_latencies([
            _sample(30.5, 0), _sample(7.25, 5), _sample(12.0, 10), _sample(99.0, 5, LatencyKind.READ),
        ])

        async def window(first: float, end: float) -> tuple[float, ...]:
            return await store.measurements.latencies(
                LatencyKind.ADD, since=T0 + timedelta(minutes=first), before=T0 + timedelta(minutes=end),
            )

        assert await window(0, 11) == (7.25, 12.0, 30.5)
        assert await window(0, 10) == (7.25, 30.5)
        assert await window(1, 10) == (7.25,)
        assert await _all(store, LatencyKind.READ) == (99.0,)
        assert await _all(store, LatencyKind.READ_NOTED) == ()

    @pytest.mark.asyncio
    async def test_samples_survive_a_reopen(self, tmp_path: Path):
        first = _store(tmp_path)
        await first.open()
        await first.measurements.record_latencies([_sample(4.0), _sample(3.0)])
        await first.close()

        second = _store(tmp_path)
        await second.open()
        try:
            assert await _all(second) == (3.0, 4.0)
        finally:
            await second.close()

    @pytest.mark.asyncio
    async def test_recording_drops_what_is_past_retention(self, store: TriageStore):
        newest = T0 + LATENCY_RETENTION
        await store.measurements.record_latencies([
            LatencySample(LatencyKind.READ, T0 - timedelta(microseconds=1), 1.0),
            _sample(2.0),
        ])

        await store.measurements.record_latencies([LatencySample(LatencyKind.ADD, newest, 3.0)])

        assert await _all(store, LatencyKind.READ) == ()
        assert await _all(store) == (2.0, 3.0)

    @pytest.mark.asyncio
    async def test_recording_nothing_changes_nothing(self, store: TriageStore):
        await store.measurements.record_latencies([])

        assert await _all(store) == ()

    @pytest.mark.parametrize('ms', [-0.1, math.nan, math.inf])
    def test_a_duration_that_is_not_finite_and_non_negative_is_refused(self, ms: float):
        with pytest.raises(ValueError, match='ms'):
            _sample(ms)

    def test_a_naive_instant_is_refused(self):
        with pytest.raises(ValueError, match='aware'):
            LatencySample(LatencyKind.ADD, T0.replace(tzinfo=None), 1.0)


class TestOverdueRepairDays:
    @pytest.mark.asyncio
    async def test_a_day_keeps_its_largest_count(self, store: TriageStore):
        measured = store.measurements
        await measured.record_overdue_repair('ep-1', 3, at=T0)
        await measured.record_overdue_repair('ep-1', 7, at=T0 + timedelta(hours=1))
        await measured.record_overdue_repair('ep-1', 2, at=T0 + timedelta(hours=2))
        await measured.record_overdue_repair('ep-1', 0, at=T0 + timedelta(days=1))
        await measured.record_overdue_repair('ep-2', 40, at=T0)

        assert dict(await measured.overdue_repair_days('ep-1')) == {
            date(2026, 12, 1): 7, date(2026, 12, 2): 0,
        }

    @pytest.mark.asyncio
    async def test_an_instant_lands_on_its_utc_day(self, store: TriageStore):
        ahead = timezone(timedelta(hours=5))

        await store.measurements.record_overdue_repair('ep-1', 1, at=datetime(2026, 12, 2, 3, tzinfo=ahead))

        assert dict(await store.measurements.overdue_repair_days('ep-1')) == {date(2026, 12, 1): 1}

    @pytest.mark.asyncio
    async def test_a_negative_count_or_a_naive_instant_writes_nothing(self, store: TriageStore):
        with pytest.raises(ValueError, match='count'):
            await store.measurements.record_overdue_repair('ep-1', -1, at=T0)
        with pytest.raises(ValueError, match='aware'):
            await store.measurements.record_overdue_repair('ep-1', 1, at=T0.replace(tzinfo=None))

        assert dict(await store.measurements.overdue_repair_days('ep-1')) == {}


_CALLS: dict[str, Callable[[TriageMeasurements], Awaitable[object]]] = {
    'record_latencies': lambda m: m.record_latencies([_sample(1.0)]),
    'latencies': lambda m: m.latencies(LatencyKind.ADD, since=T0, before=T0 + FAR),
    'record_overdue_repair': lambda m: m.record_overdue_repair('ep-1', 1, at=T0),
    'overdue_repair_days': lambda m: m.overdue_repair_days('ep-1'),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('call', _CALLS.values(), ids=_CALLS.keys())
async def test_a_closed_store_refuses_every_call(
    store: TriageStore, call: Callable[[TriageMeasurements], Awaitable[object]],
):
    measured = store.measurements
    await store.close()

    with pytest.raises(TriageStoreUnavailable) as caught:
        await call(measured)

    assert caught.value.reason is UnavailableReason.CLOSED
