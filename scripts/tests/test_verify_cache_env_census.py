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



NOW = T0 + timedelta(hours=6)
ENTRY = 'cost-class-off-gate-shared'


def _verdict(
    record: census.CensusRecord | None,
    variable: census.Variable = WD,
    *,
    hosts: tuple[str, ...] = (),
    waiting: census.WaitingNote | None = None,
    now: datetime = NOW,
) -> census.CheckVerdict:
    return census.check_verdict(record, waiting, variable, now, hosts)


class TestCheckVerdict:
    def test_a_fresh_clean_census_passes(self) -> None:
        verdict = _verdict(_record(_result()))
        assert verdict.holds
        assert verdict.remaining == ()

    def test_a_census_two_days_old_still_passes(self) -> None:
        assert _verdict(_record(_result()), now=T0 + census.CENSUS_MAX_AGE).holds

    def test_a_failing_test_of_the_other_variable_does_not_block(self) -> None:
        record = _record(_result(failing={HG: {'orchestrator': ('tests/test_a.py::test_x',)}}))
        assert _verdict(record, WD).holds
        assert not _verdict(record, HG).holds

    def test_no_census_at_all_is_not_yet(self) -> None:
        verdict = _verdict(None)
        assert not verdict.holds
        assert len(verdict.remaining) == 1
        assert 'no census' in verdict.remaining[0]

    def test_a_census_older_than_two_days_is_not_yet(self) -> None:
        late = T0 + census.CENSUS_MAX_AGE + timedelta(minutes=1)
        verdict = _verdict(_record(_result()), now=late)
        assert not verdict.holds
        assert 'older than' in verdict.remaining[0]

    def test_a_stale_census_names_the_newer_waiting_notes_reason(self) -> None:
        late = T0 + timedelta(days=3)
        note = census.WaitingNote(at=late - timedelta(hours=1), head=HEAD, reason='the audit pass at the head was observed', due_since=T0 + timedelta(days=1))
        verdict = _verdict(_record(_result()), waiting=note, now=late)
        assert 'the audit pass at the head was observed' in verdict.remaining[0]
        assert note.due_since.isoformat() in verdict.remaining[0]

    def test_an_older_waiting_note_is_not_quoted(self) -> None:
        late = T0 + timedelta(days=3)
        note = census.WaitingNote(at=T0 - timedelta(hours=1), head=HEAD, reason='stale reason', due_since=T0 - timedelta(days=1))
        verdict = _verdict(_record(_result()), waiting=note, now=late)
        assert 'stale reason' not in verdict.remaining[0]

    def test_a_not_yet_site_is_named(self) -> None:
        verdict = _verdict(_record(_result(not_yet=(('beta', 'its session timed out'),))))
        assert not verdict.holds
        assert verdict.remaining == (verdict.remaining[0],)
        assert 'beta' in verdict.remaining[0]
        assert 'its session timed out' in verdict.remaining[0]

    @pytest.mark.parametrize('site', ['orchestrator', ENTRY])
    def test_a_failing_test_of_the_variable_is_named_with_its_site(self, site: str) -> None:
        verdict = _verdict(_record(_result(failing={WD: {site: ('tests/test_a.py::test_x', 'tests/test_a.py::test_y')}})))
        assert not verdict.holds
        assert len(verdict.remaining) == 1
        assert site in verdict.remaining[0]
        assert 'tests/test_a.py::test_x' in verdict.remaining[0]

    def test_a_roster_host_with_no_result_is_named(self) -> None:
        verdict = _verdict(_record(_result()), hosts=('laptop',))
        assert not verdict.holds
        assert len(verdict.remaining) == 1
        assert 'laptop' in verdict.remaining[0]

    def test_a_host_result_seven_days_old_passes_and_older_does_not(self) -> None:
        fresh = _record(_result(), hosts={'laptop': _result(taken_at=NOW - census.HOST_RESULT_MAX_AGE)})
        stale = _record(_result(), hosts={'laptop': _result(taken_at=NOW - census.HOST_RESULT_MAX_AGE - timedelta(minutes=1))})
        assert _verdict(fresh, hosts=('laptop',)).holds
        verdict = _verdict(stale, hosts=('laptop',))
        assert not verdict.holds
        assert 'laptop' in verdict.remaining[0]
        assert 'older than' in verdict.remaining[0]

    @pytest.mark.parametrize(
        'host',
        [
            _result(failing={WD: {'alpha': ('tests/test_h.py::test_h',)}}),
            _result(not_yet=(('alpha', 'timed out'),)),
        ],
    )
    def test_a_host_result_with_a_failing_test_or_a_not_yet_site_is_named(self, host: census.CensusResult) -> None:
        verdict = _verdict(_record(_result(), hosts={'laptop': host}), hosts=('laptop',))
        assert not verdict.holds
        assert len(verdict.remaining) == 1
        assert 'laptop' in verdict.remaining[0]
        assert 'alpha' in verdict.remaining[0]

    def test_a_host_off_the_roster_is_not_required(self) -> None:
        record = _record(_result(), hosts={'gone': _result(not_yet=(('alpha', 'timed out'),))})
        assert _verdict(record).holds

    def test_home_and_git_requires_the_working_directory_switch_on_the_census(self) -> None:
        verdict = _verdict(_record(_result(switch=False)), HG)
        assert not verdict.holds
        assert 'switch' in verdict.remaining[0]
        assert _verdict(_record(_result(switch=False)), WD).holds

    def test_home_and_git_requires_the_switch_on_each_host_result(self) -> None:
        record = _record(_result(), hosts={'laptop': _result(switch=False)})
        verdict = _verdict(record, HG, hosts=('laptop',))
        assert not verdict.holds
        assert 'laptop' in verdict.remaining[0]
        both = _record(_result(), hosts={'laptop': _result()})
        assert _verdict(both, HG, hosts=('laptop',)).holds


def _last_json(out: str) -> dict:
    last = out.strip().splitlines()[-1]
    assert len(last) <= census.PREDICATE_NOTE_MAX_PAYLOAD_CHARS
    return json.loads(last)


class TestRunCheck:
    def test_a_passing_check_exits_0_and_ends_with_compact_json(self, store: census.CensusStore, capsys) -> None:
        store.write(_record(_result()))
        assert census.run_check(store, WD, NOW, ()) == 0
        out = capsys.readouterr().out
        verdict = _last_json(out)
        assert verdict['check'] == 'working-directory'
        assert verdict['verdict'] == 'pass'
        assert verdict['head'] == HEAD
        assert verdict['remaining'] == 0
        assert datetime.fromisoformat(verdict['taken_at']) == T0
        assert out.strip().splitlines()[-1] == json.dumps(verdict, separators=(',', ':'))

    def test_a_not_yet_check_exits_75_with_one_line_per_item(self, store: census.CensusStore, capsys) -> None:
        store.write(_record(_result(not_yet=(('alpha', 'timed out'), ('beta', 'killed')))))
        assert census.run_check(store, WD, NOW, ('laptop',)) == census.EXIT_NOT_YET == 75
        lines = capsys.readouterr().out.strip().splitlines()
        assert len(lines) == 4
        assert 'alpha' in lines[0] and 'beta' in lines[1] and 'laptop' in lines[2]
        verdict = json.loads(lines[-1])
        assert verdict['verdict'] == 'not yet'
        assert verdict['remaining'] == 3

    def test_no_census_exits_75(self, store: census.CensusStore, capsys) -> None:
        assert census.run_check(store, HG, NOW, ()) == 75
        verdict = _last_json(capsys.readouterr().out)
        assert verdict['taken_at'] is None
        assert verdict['head'] is None

    def test_dozens_of_remaining_sites_still_fit_the_note(self, store: census.CensusStore, capsys) -> None:
        not_yet = tuple((f'module-with-a-rather-long-name-{index}', 'its whole run with both switches on did not complete') for index in range(60))
        store.write(_record(_result(not_yet=not_yet)))
        assert census.run_check(store, WD, NOW, ()) == 75
        lines = capsys.readouterr().out.strip().splitlines()
        assert len(lines) == 61
        verdict = _last_json('\n'.join(lines))
        assert verdict['remaining'] == 60
        assert 0 < len(verdict['shown']) < 60

    def test_an_unreadable_record_exits_1(self, store: census.CensusStore) -> None:
        path = store.write(_record(_result()))
        path.write_text('[]')
        assert census.run_check(store, WD, NOW, ()) == census.EXIT_ERROR == 1

    def test_an_unreadable_waiting_note_exits_1(self, store: census.CensusStore) -> None:
        store.write(_record(_result()))
        store.root.joinpath(census.WAITING_NOTE_NAME).write_text('{}')
        assert census.run_check(store, WD, NOW, ()) == 1
