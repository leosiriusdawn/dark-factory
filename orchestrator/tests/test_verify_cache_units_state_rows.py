"""The rows the test-unit cache's loop keeps of each class and each host, through TestUnitStore
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.6)."""

from __future__ import annotations

import dataclasses
from datetime import date, datetime, timedelta
from pathlib import Path

import pytest
from _verify_cache_test_units import NOW

from orchestrator.verify_cache.units import documents as docs
from orchestrator.verify_cache.units import state
from orchestrator.verify_cache.units.store import TestUnitStore

RUST = docs.TestUnitClass.RUST
INFRA = docs.TestUnitClass.INFRA


def _store(path: Path) -> TestUnitStore:
    return TestUnitStore(path, clock=lambda: NOW)


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / 'verify_cache.db'


@pytest.fixture
def store(db_path: Path) -> TestUnitStore:
    return _store(db_path)


def _class_record(**changes: object) -> state.ClassRecord:
    record = state.ClassRecord(
        unit_class=RUST, state=docs.ClassState.LOG, state_since=NOW - timedelta(days=3),
        period_start=NOW - timedelta(days=1), merge_verifies=4, checks=120, unit_checks={},
        missed_inputs=(NOW - timedelta(days=2),), returns_to_log=(),
        filings=(state.FilingDay(date(2026, 12, 24), 3),), inhibitions=(),
    )
    return dataclasses.replace(record, **changes)


class TestLoopRecords:
    @pytest.mark.asyncio
    async def test_a_class_record_written_is_read_by_a_fresh_store(self, db_path):
        inhibited = _class_record(
            unit_checks={'panels/main.spec.ts': 3},
            inhibitions=tuple(state.Inhibition(reason, NOW) for reason in state.InhibitionReason),
        )
        await _store(db_path).write_class_record(inhibited)

        assert await _store(db_path).class_records() == {RUST: inhibited}

    @pytest.mark.asyncio
    async def test_a_class_record_written_again_replaces_it(self, store):
        await store.write_class_record(_class_record())
        await store.write_class_record(_class_record(state=docs.ClassState.ON, checks=0))

        assert await store.class_records() == {RUST: _class_record(state=docs.ClassState.ON, checks=0)}

    @pytest.mark.asyncio
    async def test_tasks_filed_in_one_day_add_up_and_leave_the_rest_of_the_class_record(self, store):
        await store.write_class_record(_class_record())
        today = NOW.date()

        await store.count_filed(RUST, today, 1)
        await store.count_filed(RUST, today, 4)

        assert await store.class_records() == {RUST: _class_record(
            filings=(state.FilingDay(date(2026, 12, 24), 3), state.FilingDay(today, 5)))}

    @pytest.mark.asyncio
    async def test_a_class_the_loop_has_no_record_of_starts_one_in_log(self, store):
        await store.count_filed(INFRA, NOW.date(), 2)

        started = state.ClassRecord.started(INFRA, NOW)
        assert await store.class_records() == {
            INFRA: dataclasses.replace(started, filings=(state.FilingDay(NOW.date(), 2),))}

    @pytest.mark.asyncio
    async def test_a_day_is_kept_for_a_week_and_then_dropped(self, store):
        today = NOW.date()
        a_week_ago, before = today - timedelta(days=7), today - timedelta(days=8)
        await store.write_class_record(_class_record(filings=(state.FilingDay(before, 10), state.FilingDay(a_week_ago, 9))))

        await store.count_filed(RUST, today, 1)

        filings = (await store.class_records())[RUST].filings
        assert filings == (state.FilingDay(a_week_ago, 9), state.FilingDay(today, 1))

    @pytest.mark.asyncio
    async def test_a_host_record_written_is_read_by_a_fresh_store(self, db_path):
        record = state.HostRecord(
            'runner-1', canary_passed_at=NOW - timedelta(days=2), canary_failing_since=NOW - timedelta(days=1),
            unusable_streak=2, canary_failed_at=NOW, canary_recovered_at=NOW - timedelta(hours=1),
            verified_at=NOW - timedelta(hours=2), merge_verified_at=NOW - timedelta(hours=3),
        )
        await _store(db_path).write_host_record(record)

        assert await _store(db_path).host_records() == (record,)

    @pytest.mark.parametrize(('changes', 'named'), [
        ({'checks': -1}, 'checks'),
        ({'merge_verifies': -1}, 'merge_verifies'),
        ({'period_start': datetime(2026, 12, 25)}, 'period_start'),
        ({'filings': (state.FilingDay(date(2026, 12, 24), -1),)}, 'filings'),
    ])
    def test_a_class_record_breaking_its_rules_is_refused(self, changes, named):
        with pytest.raises(ValueError, match=named):
            _class_record(**changes)

    def test_a_negative_streak_is_refused(self):
        with pytest.raises(ValueError, match='unusable_streak'):
            state.HostRecord('runner-1', unusable_streak=-1)
