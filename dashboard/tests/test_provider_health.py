"""The provider-health strip's reader over ``api_error`` account events (task 3328).

Every row is written by the real producer: a ``shared.api_health.ApiHealthGate``
attached to a real ``shared.cost_store.CostStore`` on injected clocks, so the
fixture's ``details`` shape is the writer's own.
"""

from __future__ import annotations

import json
import logging
import sqlite3
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

import aiosqlite
import pytest
from shared.api_health import ApiHealthGate, Probing
from shared.cost_store import API_ERROR_EVENT_TYPE, CostStore
from shared.invocation_outcome import OK, ServerError

from dashboard.data.provider_health import read_api_error_series

_NOW = datetime(2026, 12, 20, 12, 0, 0, tzinfo=UTC)
_START = _NOW - timedelta(hours=24)
_BUCKETS = 144
_TASKS = ('t0', 't1', 't2')


def _index(at: datetime) -> int:
    """The 600 s bucket *at* falls in, counted from the start of the 24 h span."""
    return int((at - _START).total_seconds() // 600)


class _Producer:
    """A real gate writing api_error rows into a real CostStore, at the wall times a test picks."""

    def __init__(self, store: CostStore) -> None:
        self.store = store
        self._wall = _START - timedelta(days=2)
        self.gate = ApiHealthGate(monotonic_clock=self._monotonic, wall_clock=lambda: self._wall)
        self.gate.attach_cost_store(store, project_id='dark_factory', run_id='run-3328')

    def _monotonic(self) -> float:
        return (self._wall - _START).total_seconds()

    async def five_xx(self, at: datetime, n: int = 1) -> list[datetime]:
        """*n* 529s across three tasks, one second apart from *at*; the wall time of each row."""
        stamps = []
        for i in range(n):
            self._wall = at + timedelta(seconds=i)
            stamps.append(self._wall)
            await self.gate.report(
                ServerError(status=529), task_id=_TASKS[i % 3], account='max-a', role='implementer',
            )
        return stamps

    async def ok(self, at: datetime) -> None:
        self._wall = at
        await self.gate.report(OK(), task_id='t9', account='max-a', role='implementer')


@asynccontextmanager
async def _producer(path: Path) -> AsyncIterator[_Producer]:
    async with CostStore(path) as store:
        yield _Producer(store)


@asynccontextmanager
async def _read_conns(*paths: Path) -> AsyncIterator[list[aiosqlite.Connection]]:
    conns = []
    try:
        for path in paths:
            conn = await aiosqlite.connect(str(path))
            conn.row_factory = aiosqlite.Row
            conns.append(conn)
        yield conns
    finally:
        for conn in conns:
            await conn.close()


async def _series(*paths: Path) -> dict:
    async with _read_conns(*paths) as conns:
        series = await read_api_error_series(conns, now=_NOW)
    assert series is not None
    return series


def _rows(path: Path) -> list[dict]:
    with sqlite3.connect(str(path)) as conn:
        return [
            json.loads(details)
            for (details,) in conn.execute(
                'SELECT details FROM account_events WHERE event_type = ? ORDER BY id',
                (API_ERROR_EVENT_TYPE,),
            )
        ]


def _nonzero(values: Sequence[object]) -> dict[int, object]:
    return {i: v for i, v in enumerate(values) if v not in (0, None, False)}


class TestBuckets:
    async def test_144_half_open_ten_minute_buckets_the_last_ending_at_now(self, tmp_path: Path) -> None:
        path = tmp_path / 'runs.db'
        async with _producer(path) as producer:
            for at in (
                _START + timedelta(seconds=1),
                _NOW - timedelta(seconds=601),
                _NOW - timedelta(seconds=600),
                _NOW - timedelta(seconds=1),
            ):
                await producer.five_xx(at)

        series = await _series(path)

        assert (series['bucket_secs'], series['hours']) == (600, 24)
        assert len(series['failures']) == len(series['peak_rate']) == len(series['degraded']) == _BUCKETS
        assert _nonzero(series['failures']) == {0: 1, _BUCKETS - 2: 1, _BUCKETS - 1: 2}

    async def test_no_rows_read_an_all_zero_series(self, tmp_path: Path) -> None:
        path = tmp_path / 'runs.db'
        async with _producer(path):
            pass

        series = await _series(path)

        assert _nonzero(series['failures']) == {}
        assert _nonzero(series['peak_rate']) == {}
        assert _nonzero(series['degraded']) == {}

    async def test_a_storm_counts_its_rows_and_marks_its_bucket_degraded(self, tmp_path: Path) -> None:
        path = tmp_path / 'runs.db'
        storm_at = _NOW - timedelta(hours=3) + timedelta(seconds=30)
        lone_at = _NOW - timedelta(hours=10) + timedelta(seconds=30)
        async with _producer(path) as producer:
            await producer.ok(lone_at - timedelta(seconds=5))
            await producer.five_xx(lone_at)
            await producer.five_xx(storm_at, n=8)
        rows = _rows(path)
        assert rows[0]['state_after'] == 'Closed' and rows[-1]['state_after'] == 'Open', 'premise: the storm trips'

        series = await _series(path)

        assert _nonzero(series['failures']) == {_index(lone_at): 1, _index(storm_at): 8}
        assert _nonzero(series['degraded']) == {_index(storm_at): True}
        assert series['peak_rate'][_index(lone_at)] == pytest.approx(rows[0]['failure_rate'])
        assert series['peak_rate'][_index(storm_at)] == pytest.approx(
            max(row['failure_rate'] for row in rows[1:])
        )
        assert _nonzero(series['peak_rate']).keys() == {_index(lone_at), _index(storm_at)}

    async def test_a_probing_row_marks_its_bucket_degraded(self, tmp_path: Path) -> None:
        """No 5xx leaves the gate Probing, but the reader reads the writer's whole degraded vocabulary."""
        path = tmp_path / 'runs.db'
        storm_at = _NOW - timedelta(hours=2)
        probing_at = _NOW - timedelta(hours=1)
        async with _producer(path) as producer:
            await producer.five_xx(storm_at, n=8)
            details = {**_rows(path)[-1], 'state_after': Probing.__name__}
            await producer.store.save_api_error_event(
                account_name='max-a', project_id='dark_factory', run_id='run-3328',
                details=json.dumps(details), created_at=probing_at.isoformat(),
            )

        series = await _series(path)

        assert _nonzero(series['degraded']) == {_index(storm_at): True, _index(probing_at): True}


class TestExclusions:
    async def test_rows_older_than_24h_and_other_event_types_are_left_out(self, tmp_path: Path) -> None:
        path = tmp_path / 'runs.db'
        recent_at = _NOW - timedelta(hours=1)
        async with _producer(path) as producer:
            await producer.five_xx(_NOW - timedelta(hours=25), n=8)
            await producer.five_xx(recent_at)
            await producer.store.save_account_event(
                account_name='max-a', event_type='cap_hit', project_id='dark_factory',
                run_id='run-3328', details=None, created_at=recent_at.isoformat(),
            )

        series = await _series(path)

        assert _nonzero(series['failures']) == {_index(recent_at): 1}


class TestMerge:
    async def test_two_dbs_sum_failures_and_take_the_peak_rate(self, tmp_path: Path) -> None:
        first, second = tmp_path / 'a.db', tmp_path / 'b.db'
        at = _NOW - timedelta(hours=4)
        async with _producer(first) as producer:
            await producer.ok(at - timedelta(seconds=5))
            await producer.five_xx(at)
        async with _producer(second) as producer:
            await producer.five_xx(at + timedelta(seconds=5))
        rates = [_rows(first)[0]['failure_rate'], _rows(second)[0]['failure_rate']]
        assert rates[0] != rates[1], 'premise: the two DBs record different rates'

        series = await _series(first, second)

        assert _nonzero(series['failures']) == {_index(at): 2}
        assert series['peak_rate'][_index(at)] == pytest.approx(max(rates))


class TestUnreadable:
    async def test_a_none_connection_is_skipped(self, tmp_path: Path) -> None:
        path = tmp_path / 'runs.db'
        at = _NOW - timedelta(hours=1)
        async with _producer(path) as producer:
            await producer.five_xx(at)

        async with _read_conns(path) as conns:
            series = await read_api_error_series([None, *conns], now=_NOW)

        assert series is not None
        assert _nonzero(series['failures']) == {_index(at): 1}

    async def test_no_readable_db_is_none_not_an_empty_series(self, tmp_path: Path) -> None:
        assert await read_api_error_series([None, None], now=_NOW) is None
        assert await read_api_error_series([], now=_NOW) is None

    async def test_a_db_without_the_table_is_unread(self, tmp_path: Path) -> None:
        path = tmp_path / 'empty.db'
        sqlite3.connect(str(path)).close()

        async with _read_conns(path) as conns:
            assert await read_api_error_series(conns, now=_NOW) is None


class TestUnparsedFields:
    @pytest.mark.parametrize('details', ['not json', None, '[0.9]'])
    async def test_a_row_with_unread_details_is_one_failure_with_no_rate_and_not_degraded(
        self, tmp_path: Path, details: str | None,
    ) -> None:
        path = tmp_path / 'runs.db'
        at = _NOW - timedelta(hours=1)
        async with _producer(path) as producer:
            await producer.store.save_api_error_event(
                account_name='max-a', project_id='dark_factory', run_id='run-3328',
                details=details, created_at=at.isoformat(),
            )

        series = await _series(path)

        assert _nonzero(series['failures']) == {_index(at): 1}
        assert _nonzero(series['peak_rate']) == {}
        assert _nonzero(series['degraded']) == {}

    async def test_a_row_with_an_unreadable_created_at_is_left_out_with_a_warning(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        path = tmp_path / 'runs.db'
        at = _NOW - timedelta(hours=1)
        async with _producer(path) as producer:
            await producer.five_xx(at)
            await producer.store.save_api_error_event(
                account_name='max-a', project_id='dark_factory', run_id='run-3328',
                details=json.dumps(_rows(path)[-1]), created_at='not a timestamp',
            )

        with caplog.at_level(logging.WARNING, logger='dashboard.data.provider_health'):
            series = await _series(path)

        assert _nonzero(series['failures']) == {_index(at): 1}
        warnings = [r.getMessage() for r in caplog.records if r.name == 'dashboard.data.provider_health']
        assert len(warnings) == 1 and '1 api_error rows left out' in warnings[0], warnings
