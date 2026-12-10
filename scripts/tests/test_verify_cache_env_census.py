"""Tests for scripts/verify_cache_env_census.py: the test-environment census and its two checks
(plans/verify-result-cache-prd-a7-per-test.md A7.7, A7.15 row 46, A7.20)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest
import verify_cache_env_census as census
from orchestrator.verify_cache.defect_filing import DefectTable

from df_test_environment import EMPTY_HOME_ENV, TEMP_WORKDIR_ENV

WD = census.Variable.WORKING_DIRECTORY
HG = census.Variable.HOME_AND_GIT
HEAD = 'a' * 40
T0 = datetime(2026, 12, 1, 6, 0, tzinfo=UTC)


def _result(
    *,
    taken_at: datetime = T0,
    head: str = HEAD,
    switch: bool = True,
    failing: dict[census.Variable, dict[str, tuple[str, ...]]] | None = None,
    not_yet: tuple[tuple[str, str], ...] = (),
    flakes: tuple[tuple[str, str], ...] = (),
) -> census.CensusResult:
    return census.CensusResult(
        head=head,
        taken_at=taken_at,
        holds_working_directory_switch=switch,
        failing=failing or {},
        not_yet=not_yet,
        flakes=flakes,
    )


def _record(result: census.CensusResult, hosts: dict[str, census.CensusResult] | None = None) -> census.CensusRecord:
    return census.CensusRecord(census_id=census.census_id_of(result), dispatcher=result, hosts=hosts or {})


@pytest.fixture
def store(tmp_path: Path) -> census.CensusStore:
    return census.CensusStore.of(tmp_path / 'main')


class TestVariable:
    def test_values_env_names_and_tables(self) -> None:
        assert [variable.value for variable in census.Variable] == ['working-directory', 'home-and-git']
        assert WD.env_name == TEMP_WORKDIR_ENV == 'DF_TEST_TEMP_WORKDIR'
        assert HG.env_name == EMPTY_HOME_ENV == 'DF_TEST_EMPTY_HOME'
        assert WD.table is DefectTable.CENSUS_WORKING_DIRECTORY
        assert HG.table is DefectTable.CENSUS_HOME_AND_GIT


class TestCensusRecordStore:
    def test_store_lives_under_the_main_checkouts_data_dir(self, tmp_path: Path) -> None:
        assert census.CensusStore.of(tmp_path).root == tmp_path / 'data' / 'verify_cache' / 'env_census'

    def test_dispatcher_result_round_trips_with_format_1_on_disk(self, store: census.CensusStore) -> None:
        result = _result(
            taken_at=datetime(2026, 12, 1, 7, 0, tzinfo=timezone(timedelta(hours=2))),
            failing={WD: {'orchestrator': ('tests/test_a.py::test_x',)}, HG: {'cost-class-off-gate-shared': ('tests/test_b.py::test_y[1]',)}},
            not_yet=(('beta', 'its audit session did not complete'),),
            flakes=(('orchestrator', 'tests/test_c.py::test_z'),),
        )
        record = _record(result)
        path = store.write(record)
        assert json.loads(path.read_text())['format'] == 1
        assert store.newest() == record

    def test_a_hosts_entry_round_trips_in_the_same_shape(self, store: census.CensusStore) -> None:
        host = _result(taken_at=T0 - timedelta(days=3), switch=False, not_yet=(('alpha', 'timed out'),))
        record = _record(_result(), hosts={'laptop': host})
        store.write(record)
        assert store.newest() == record
        assert store.newest().hosts['laptop'] == host  # type: ignore[union-attr]

    def test_newest_and_previous_by_taken_at(self, store: census.CensusStore) -> None:
        assert store.newest() is None
        assert store.previous() is None
        middle, last, first = (_record(_result(taken_at=T0 + timedelta(hours=hours))) for hours in (24, 48, 0))
        store.write(middle)
        assert store.newest() == middle
        assert store.previous() is None
        store.write(last)
        store.write(first)
        assert store.newest() == last
        assert store.previous() == middle

    @pytest.mark.parametrize(
        ('mutate', 'field'),
        [
            (lambda payload: payload.pop('census_id'), 'census_id'),
            (lambda payload: payload['dispatcher'].pop('head'), 'head'),
            (lambda payload: payload.__setitem__('format', 2), 'format'),
            (lambda payload: payload['dispatcher'].__setitem__('taken_at', '2026-12-01T06:00:00'), 'taken_at'),
            (lambda payload: payload['dispatcher']['failing'].pop('home-and-git'), 'failing'),
        ],
    )
    def test_an_unreadable_record_names_the_file_and_the_field(self, store: census.CensusStore, mutate, field: str) -> None:
        path = store.write(_record(_result()))
        payload = json.loads(path.read_text())
        mutate(payload)
        path.write_text(json.dumps(payload))
        with pytest.raises(census.CensusRecordUnreadable) as caught:
            store.newest()
        assert caught.value.path == path
        assert str(path) in str(caught.value)
        assert field in str(caught.value)

    def test_a_record_that_is_not_json_is_unreadable(self, store: census.CensusStore) -> None:
        path = store.write(_record(_result()))
        path.write_text('{not json')
        with pytest.raises(census.CensusRecordUnreadable, match=str(path)):
            store.newest()

    def test_the_waiting_note_round_trips_and_an_absent_one_is_none(self, store: census.CensusStore) -> None:
        assert store.waiting() is None
        note = census.WaitingNote(at=T0, head=HEAD, reason='the audit pass at the head was observed', due_since=T0 - timedelta(days=3))
        store.write_waiting(note)
        assert store.waiting() == note

    def test_an_unreadable_waiting_note_names_its_file(self, store: census.CensusStore) -> None:
        store.write_waiting(census.WaitingNote(at=T0, head=HEAD, reason='r', due_since=T0))
        note_path = store.root / census.WAITING_NOTE_NAME
        note_path.write_text(json.dumps({'at': T0.isoformat(), 'head': HEAD}))
        with pytest.raises(census.CensusRecordUnreadable, match='reason'):
            store.waiting()

