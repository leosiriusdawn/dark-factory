"""The latency samples of add_memory and of read decoration: buffered in memory, written by a flush.

The subject is ``server/triage_latency.py::LatencyLog`` over a real
TriageStore, and the one sample the real add_memory tool notes per fresh,
triaged, unsteered write.
"""

from __future__ import annotations

import dataclasses
import json
from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from _triage_observer_fixtures import T0, SettableClock, store_at
from _triage_writer_fixtures import CHILD_TEXT, SteppedClock, writer_rig

from fused_memory.server.triage_latency import LatencyLog, LatencyStatus
from fused_memory.services.triage_evidence import Phase
from fused_memory.services.triage_measurements import LatencyKind
from fused_memory.services.triage_store import TriageStore, TriageStoreUnavailable

pytestmark = pytest.mark.medium


@pytest_asyncio.fixture
async def store(tmp_path: Path) -> AsyncIterator[TriageStore]:
    opened = store_at(tmp_path / 'store')
    await opened.open()
    try:
        yield opened
    finally:
        await opened.close()


async def recorded(store: TriageStore, clock: SettableClock) -> dict[LatencyKind, tuple[float, ...]]:
    """Every durable sample, by kind."""
    day = timedelta(days=1)
    found = {
        kind: await store.measurements.latencies(kind, since=clock.now - day, before=clock.now + day)
        for kind in LatencyKind
    }
    return {kind: values for kind, values in found.items() if values}


class TestLatencyLog:
    @pytest.mark.asyncio
    async def test_each_note_is_one_sample_of_its_kind(self, store: TriageStore):
        timer, clock = SteppedClock(), SettableClock()
        log = LatencyLog(store.measurements, clock=clock, timer=timer)
        since = log.now()
        timer.advance(0.25)
        log.note_add(since)
        timer.advance(0.25)
        log.note_read(since, noted=False)
        log.note_read(log.now(), noted=True)
        assert log.status() == LatencyStatus(buffered=3, dropped=0)
        assert await recorded(store, clock) == {}

        assert await log.flush() == 3

        assert await recorded(store, clock) == {
            LatencyKind.ADD: (250.0,), LatencyKind.READ: (500.0,), LatencyKind.READ_NOTED: (0.0,),
        }
        assert log.status() == LatencyStatus(buffered=0, dropped=0)
        assert await log.flush() == 0

    @pytest.mark.asyncio
    async def test_a_sample_is_stamped_when_it_is_noted(self, store: TriageStore):
        clock = SettableClock()
        log = LatencyLog(store.measurements, clock=clock, timer=SteppedClock())
        log.note_add(log.now())
        clock.advance(timedelta(hours=1))

        await log.flush()

        assert await store.measurements.latencies(LatencyKind.ADD, since=T0, before=T0 + timedelta(seconds=1)) == (0.0,)

    @pytest.mark.asyncio
    async def test_past_its_capacity_the_newest_is_dropped_and_counted(self, store: TriageStore):
        timer, clock = SteppedClock(), SettableClock()
        log = LatencyLog(store.measurements, clock=clock, timer=timer, capacity=2)
        since = log.now()
        for _ in range(3):
            timer.advance(1.0)
            log.note_add(since)

        assert log.status() == LatencyStatus(buffered=2, dropped=1)
        await log.flush()
        assert await recorded(store, clock) == {LatencyKind.ADD: (1000.0, 2000.0)}

    @pytest.mark.asyncio
    async def test_a_failed_flush_keeps_its_samples_for_the_next(self, tmp_path: Path):
        store = store_at(tmp_path / 'store')
        timer, clock = SteppedClock(), SettableClock()
        log = LatencyLog(store.measurements, clock=clock, timer=timer, capacity=2)
        since = log.now()
        timer.advance(1.0)
        log.note_add(since)
        with pytest.raises(TriageStoreUnavailable):
            await log.flush()
        timer.advance(1.0)
        log.note_add(since)
        log.note_add(since)
        assert log.status() == LatencyStatus(buffered=2, dropped=1)

        await store.open()
        try:
            assert await log.flush() == 2
            assert await recorded(store, clock) == {LatencyKind.ADD: (1000.0, 2000.0)}
        finally:
            await store.close()

    def test_a_clock_that_fails_drops_the_sample_with_a_warning_and_never_raises(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ):
        def broken() -> Any:
            raise OSError('no clock')

        log = LatencyLog(store_at(tmp_path / 'store').measurements, clock=broken, timer=SteppedClock())

        log.note_add(log.now())
        log.note_read(log.now(), noted=True)

        assert log.status() == LatencyStatus(buffered=0, dropped=2)
        warnings = [r for r in caplog.records if r.name == 'fused_memory.server.triage_latency']
        assert [(r.levelname, 'no clock' in str(r.exc_info and r.exc_info[1])) for r in warnings] == [('WARNING', True)] * 2


class TestTheAddMemoryTool:
    @pytest.mark.asyncio
    async def test_a_fresh_triaged_write_is_timed_across_the_whole_handler(
        self, tmp_path, mock_config, build_memory_service,
    ):
        async with writer_rig(tmp_path, mock_config, build_memory_service, phase=Phase.SHADOW) as rig:
            async def slow_store() -> None:
                rig.latency_timer.advance(0.75)

            rig.mem0.on_add = slow_store

            await rig.add()
            await rig.latency.flush()

            assert await recorded(rig.controller.store, rig.controller_clock) == {LatencyKind.ADD: (750.0,)}

    @pytest.mark.asyncio
    async def test_only_a_fresh_unsteered_triaged_write_is_a_sample(
        self, tmp_path, mock_config, build_memory_service,
    ):
        async with writer_rig(tmp_path, mock_config, build_memory_service, phase=Phase.SHADOW) as rig:
            await rig.add()
            assert rig.latency.status().buffered == 1

            assert (await rig.add())['write_outcome'] == 'replayed'
            assert 'error' in await rig.add(f'{CHILD_TEXT} refused', category='no_such_category')
            await rig.add(f'{CHILD_TEXT} steered', metadata={'allow_near_duplicate': True})
            rig.config.write_triage.enabled = False
            await rig.add(f'{CHILD_TEXT} untriaged', metadata={'allow_near_duplicate': True})

            assert rig.latency.status() == LatencyStatus(buffered=1, dropped=0)

    @pytest.mark.asyncio
    async def test_the_reply_is_the_same_with_and_without_a_log(
        self, tmp_path, mock_config, build_memory_service,
    ):
        acks = []
        for name, timed in (('timed', True), ('plain', False)):
            async with writer_rig(
                tmp_path / name, mock_config, build_memory_service, phase=Phase.SHADOW, timed=timed,
            ) as rig:
                acks.append(json.dumps(await rig.add(), sort_keys=True))

        assert acks[0] == acks[1]
        assert 'latency' not in acks[0]


def test_the_status_is_a_frozen_record():
    status = LatencyStatus(buffered=0, dropped=0)
    for field in dataclasses.fields(status):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(status, field.name, 1)
