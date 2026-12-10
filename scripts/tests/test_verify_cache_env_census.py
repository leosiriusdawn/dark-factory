"""Tests for scripts/verify_cache_env_census.py: the test-environment census and its two checks
(plans/verify-result-cache-prd-a7-per-test.md A7.7, A7.15 row 46, A7.20)."""

from __future__ import annotations

import asyncio
import json
import sys
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest
import verify_cache_env_census as census
from _predicate_exit import EXIT_ERROR, EXIT_NOT_YET
from env_census_tree import Project, committed_checkout, lane_entry, main_checkout
from orchestrator.offline_lane_records import (
    EndedBy,
    FailureRecord,
    Leg,
    Phase,
    RunRecord,
    RunRecordStore,
)
from orchestrator.predicate_output import PREDICATE_NOTE_MAX_PAYLOAD_CHARS
from orchestrator.verify import parse_pytest_failures
from orchestrator.verify_cache import observation_store
from orchestrator.verify_cache.audit_run import AUDIT_COMMAND, unlinked
from orchestrator.verify_cache.defect_filing import (
    DefectRow,
    DefectTable,
    Filed,
    FilingInProgress,
    FilingRun,
    Instrument,
    RunRecordUnreadable,
)
from orchestrator.verify_cache.observation_store import (
    CpuTimes,
    ModulePass,
    ObservationStore,
    Observed,
)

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
    failing_plain: tuple[tuple[str, str], ...] = (),
) -> census.CensusResult:
    return census.CensusResult(
        head=head,
        taken_at=taken_at,
        holds_working_directory_switch=switch,
        failing=failing or {},
        not_yet=not_yet,
        flakes=flakes,
        failing_plain=failing_plain,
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
            failing_plain=(('orchestrator', 'tests/test_d.py::test_w'),),
        )
        record = _record(result)
        path = store.write(record)
        on_disk = json.loads(path.read_text())
        assert on_disk['format'] == 1
        assert on_disk['dispatcher']['failing_plain'] == [['orchestrator', 'tests/test_d.py::test_w']]
        assert store.newest() == record

    def test_a_hosts_entry_round_trips_in_the_same_shape(self, store: census.CensusStore) -> None:
        host = _result(taken_at=T0 - timedelta(days=3), switch=False, not_yet=(('alpha', 'timed out'),))
        record = _record(_result(), hosts={'laptop': host})
        store.write(record)
        read = store.newest()
        assert read == record
        assert read is not None and read.hosts['laptop'] == host

    def test_newest_by_taken_at(self, store: census.CensusStore) -> None:
        assert store.newest() is None
        middle, last, first = (_record(_result(taken_at=T0 + timedelta(hours=hours))) for hours in (24, 48, 0))
        store.write(middle)
        assert store.newest() == middle
        store.write(last)
        store.write(first)
        assert store.newest() == last

    @pytest.mark.parametrize(
        ('mutate', 'field'),
        [
            (lambda payload: payload.pop('census_id'), 'census_id'),
            (lambda payload: payload['dispatcher'].pop('head'), 'head'),
            (lambda payload: payload.__setitem__('format', 2), 'format'),
            (lambda payload: payload['dispatcher'].__setitem__('taken_at', '2026-12-01T06:00:00'), 'taken_at'),
            (lambda payload: payload['dispatcher']['failing'].pop('home-and-git'), 'failing'),
            (lambda payload: payload['dispatcher'].pop('failing_plain'), 'failing_plain'),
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

    def test_a_test_failing_plain_too_blocks_neither_check(self) -> None:
        plain = (('alpha', 'tests/test_a.py::test_old'),)
        record = _record(_result(failing_plain=plain), hosts={'laptop': _result(failing_plain=plain)})
        assert _verdict(record, WD, hosts=('laptop',)).holds
        assert _verdict(record, HG, hosts=('laptop',)).holds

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
    assert len(last) <= PREDICATE_NOTE_MAX_PAYLOAD_CHARS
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
        assert census.run_check(store, WD, NOW, ('laptop',)) == EXIT_NOT_YET == 75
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
        assert census.run_check(store, WD, NOW, ()) == EXIT_ERROR == 1

    def test_an_unreadable_waiting_note_exits_1(self, store: census.CensusStore) -> None:
        store.write(_record(_result()))
        store.root.joinpath(census.WAITING_NOTE_NAME).write_text('{}')
        assert census.run_check(store, WD, NOW, ()) == 1


class _Records:
    """A main checkout under tmp_path with real lane run records and real O6a pass records."""

    def __init__(self, main: Path) -> None:
        self.main = main
        self.observations = ObservationStore(main / 'observations')
        self.stores = census.CensusStores.of(main, self.observations)

    @property
    def census(self) -> census.CensusStore:
        return self.stores.census

    def lane_pass(
        self,
        command: str,
        started_at: datetime,
        *,
        head: str = HEAD,
        failures: tuple[str, ...] = (),
        session_complete: bool = True,
        ended_by: EndedBy = EndedBy.EXIT,
        minutes: int = 30,
        detect: bool = True,
    ) -> RunRecord | None:
        lane = RunRecordStore(self.main, clock=lambda: started_at)
        lane_pass = lane.allocate_pass(command, Leg.GENERIC, head)
        if not detect:
            return None
        record = RunRecord(
            command=command, leg=Leg.GENERIC.value, head=head, phase=Phase.DETECT.value,
            started_at=started_at, ended_at=started_at + timedelta(minutes=minutes),
            returncode=1 if failures else 0, ended_by=ended_by.value, output_path='/dev/null', junit_path=None,
            failures=tuple(FailureRecord(node, 'failed', 'boom') for node in failures),
            ids_available=True, outcomes=None, session_complete=session_complete, probe=None,
        )
        lane.write_run(lane_pass, record)
        return record

    def audit_pass(self, started_at: datetime, **settings) -> RunRecord | None:
        return self.lane_pass(AUDIT_COMMAND, started_at, **settings)

    def pass_record(
        self, started_at: datetime, observed: Observed = Observed.NO, *, head: str = HEAD, modules: dict[str, bool] | None = None,
    ) -> None:
        passes = tuple(
            ModulePass(module, CpuTimes(1.0, 0.5), EndedBy.EXIT, completed) for module, completed in (modules or {}).items()
        )
        run_dir = self.observations.new_run_directory(started_at)
        self.observations.write_record(run_dir, observation_store.PassRecord(head, observed, started_at, passes))


@pytest.fixture
def records(tmp_path: Path) -> _Records:
    return _Records(tmp_path / 'main')


AUDIT_AT = T0 + timedelta(hours=1)
LATER = AUDIT_AT + timedelta(hours=3)


def _gate(records: _Records, now: datetime = LATER, every_hours: float = 24.0):
    return census.census_gate(records.stores, HEAD, every_hours, now)


class TestCensusGate:
    def test_a_census_younger_than_every_hours_is_not_due(self, records: _Records, capsys) -> None:
        records.census.write(_record(_result(taken_at=LATER - timedelta(hours=23))))
        records.audit_pass(AUDIT_AT)
        assert census.is_due(records.census.newest(), 24.0, LATER) is False
        assert _gate(records) == 0
        out = capsys.readouterr().out
        assert 'next due' in out
        assert (LATER + timedelta(hours=1)).isoformat() in out
        assert len(list(records.census.root.glob('census-*.json'))) == 1
        assert records.census.waiting() is None

    def test_an_older_census_or_none_is_due(self, records: _Records) -> None:
        assert census.is_due(records.census.newest(), 24.0, LATER) is True
        records.census.write(_record(_result(taken_at=LATER - timedelta(hours=24))))
        assert census.is_due(records.census.newest(), 24.0, LATER) is True

    def test_an_observed_audit_pass_makes_the_census_wait_and_stay_due(self, records: _Records, capsys) -> None:
        records.audit_pass(AUDIT_AT)
        records.pass_record(AUDIT_AT + timedelta(minutes=1), Observed.YES)
        assert _gate(records) == 0
        note = records.census.waiting()
        assert note is not None
        assert note.head == HEAD
        assert note.at == LATER
        assert 'observed' in note.reason
        assert 'observed' in capsys.readouterr().out
        assert census.is_due(records.census.newest(), 24.0, LATER)

        second_audit = LATER + timedelta(hours=1)
        records.audit_pass(second_audit)
        records.pass_record(second_audit + timedelta(minutes=1), Observed.NO)
        comparison = _gate(records, now=second_audit + timedelta(hours=1))
        assert isinstance(comparison, census.Comparison)
        assert comparison.detect.started_at == second_audit
        assert comparison.pass_record is not None
        assert comparison.pass_record.observed is Observed.NO

    def test_a_pass_record_outside_the_detects_window_is_not_its_own(self, records: _Records) -> None:
        records.audit_pass(AUDIT_AT, minutes=30)
        records.pass_record(AUDIT_AT + timedelta(minutes=31), Observed.YES)
        records.pass_record(AUDIT_AT - timedelta(minutes=1), Observed.YES)
        records.pass_record(AUDIT_AT + timedelta(minutes=5), Observed.YES, head='b' * 40)
        comparison = _gate(records)
        assert isinstance(comparison, census.Comparison)
        assert comparison.pass_record is None

    def test_an_audit_pass_with_no_pass_record_is_unobserved_and_runs(self, records: _Records) -> None:
        detect = records.audit_pass(AUDIT_AT)
        comparison = _gate(records)
        assert isinstance(comparison, census.Comparison)
        assert comparison.head == HEAD
        assert comparison.detect == detect
        assert comparison.pass_record is None

    def test_the_newest_audit_pass_at_the_head_with_a_detect_is_compared(self, records: _Records) -> None:
        records.audit_pass(AUDIT_AT)
        records.audit_pass(AUDIT_AT + timedelta(hours=1), head='b' * 40)
        records.audit_pass(AUDIT_AT + timedelta(hours=2), detect=False)
        comparison = _gate(records)
        assert isinstance(comparison, census.Comparison)
        assert comparison.detect.started_at == AUDIT_AT

    def test_no_audit_pass_at_the_head_waits_with_its_own_reason(self, records: _Records, capsys) -> None:
        records.audit_pass(AUDIT_AT, head='b' * 40)
        assert _gate(records) == 0
        note = records.census.waiting()
        assert note is not None
        assert AUDIT_COMMAND in note.reason
        assert 'observed' not in note.reason
        assert note.reason in capsys.readouterr().out

    def test_due_for_more_than_two_days_is_said(self, records: _Records, capsys) -> None:
        records.census.write(_record(_result(taken_at=T0)))
        now = T0 + timedelta(hours=24) + timedelta(days=2, minutes=1)
        assert _gate(records, now=now) == 0
        note = records.census.waiting()
        assert note is not None
        assert note.due_since == T0 + timedelta(hours=24)
        assert 'has been due for more than' in capsys.readouterr().out

    def test_due_for_less_than_two_days_is_not_said(self, records: _Records, capsys) -> None:
        records.census.write(_record(_result(taken_at=T0)))
        assert _gate(records, now=T0 + timedelta(hours=30)) == 0
        assert 'has been due for more than' not in capsys.readouterr().out

    def test_with_no_census_due_since_carries_over_from_the_earlier_note(self, records: _Records, capsys) -> None:
        first = T0
        assert _gate(records, now=first) == 0
        note = records.census.waiting()
        assert note is not None and note.due_since == first
        now = first + timedelta(days=2, hours=1)
        assert _gate(records, now=now) == 0
        later_note = records.census.waiting()
        assert later_note is not None
        assert later_note.at == now
        assert later_note.due_since == first
        assert 'has been due for more than' in capsys.readouterr().out

    def test_a_malformed_pass_record_cannot_run(self, records: _Records) -> None:
        records.audit_pass(AUDIT_AT)
        run_dir = records.observations.new_run_directory(AUDIT_AT)
        (run_dir / 'pass.json').write_text('{}')
        assert _gate(records) == EXIT_ERROR

    def test_an_unreadable_newest_census_cannot_run(self, records: _Records) -> None:
        path = records.census.write(_record(_result()))
        path.write_text('{}')
        records.audit_pass(AUDIT_AT)
        assert _gate(records) == EXIT_ERROR

    def test_every_printed_line_is_a_comment(self, records: _Records, capsys) -> None:
        records.census.write(_record(_result(taken_at=T0)))
        _gate(records, now=T0 + timedelta(days=4))
        lines = capsys.readouterr().out.splitlines()
        assert lines
        assert all(line.startswith('# ') for line in lines)


def _project(root: Path) -> Project:
    return Project(
        root,
        {'alpha': 'pytest alpha-tests', 'beta': 'pytest beta-tests'},
        [
            lane_entry('cost-class-off-gate-shared', 'shared'),
            lane_entry('cost-class-off-gate-off', 'off', enabled=False),
            lane_entry('warm-lane-bash'),
            lane_entry(AUDIT_COMMAND, command='uv run orchestrator verify-cache audit-run'),
        ],
    )


def _site(sites: tuple[census.Site, ...], name: str) -> census.Site:
    return next(site for site in sites if site.name == name)


class TestBaselines:
    @pytest.fixture
    def sites(self, tmp_path: Path) -> tuple[census.Site, ...]:
        return census.census_sites(_project(tmp_path / 'tree').config())

    def test_sites_are_the_audit_modules_then_the_enabled_cost_class_entries(self, sites) -> None:
        assert [site.name for site in sites] == ['alpha', 'beta', 'cost-class-off-gate-shared']
        assert isinstance(sites[0], census.ModuleSite)
        assert isinstance(sites[2], census.LaneEntrySite)
        assert census.COST_CLASS_ENTRY_PREFIX == 'cost-class-off-gate-'

    def _comparison(self, records: _Records, failures: tuple[str, ...], **settings) -> census.Comparison:
        records.audit_pass(AUDIT_AT, failures=failures, **settings)
        comparison = census.audit_comparison(records.stores.lane, records.observations.records(), HEAD, LATER)
        assert isinstance(comparison, census.Comparison)
        return comparison

    def _baseline(self, records: _Records, sites, name: str, comparison: census.Comparison):
        return census.baseline_of(_site(sites, name), comparison, records.stores.lane, LATER)

    def test_a_modules_failing_set_is_its_pytest_nodes_in_the_audit_detect(self, records: _Records, sites) -> None:
        comparison = self._comparison(
            records,
            ('alpha::tests/test_a.py::test_x', 'alpha::__leg__.py::lint', 'beta::tests/test_b.py::test_y', 'not-a-node'),
        )
        assert self._baseline(records, sites, 'alpha', comparison) == census.LaneBaseline(frozenset({'tests/test_a.py::test_x'}))
        assert self._baseline(records, sites, 'beta', comparison) == census.LaneBaseline(frozenset({'tests/test_b.py::test_y'}))

    def test_a_module_the_pass_record_lists_incomplete_or_omits_is_not_yet(self, records: _Records, sites) -> None:
        records.pass_record(AUDIT_AT + timedelta(minutes=1), modules={'alpha': False})
        comparison = self._comparison(records, ())
        assert comparison.pass_record is not None
        alpha = self._baseline(records, sites, 'alpha', comparison)
        beta = self._baseline(records, sites, 'beta', comparison)
        assert isinstance(alpha, census.NotYet) and 'alpha' in alpha.reason
        assert isinstance(beta, census.NotYet) and 'beta' in beta.reason

    def test_a_module_the_pass_record_lists_complete_is_comparable(self, records: _Records, sites) -> None:
        records.pass_record(AUDIT_AT + timedelta(minutes=1), modules={'alpha': True, 'beta': True})
        comparison = self._comparison(records, ('alpha::t.py::x',), session_complete=False)
        assert self._baseline(records, sites, 'alpha', comparison) == census.LaneBaseline(frozenset({'t.py::x'}))

    @pytest.mark.parametrize('complete', [True, False])
    def test_without_a_pass_record_the_detects_session_decides(self, records: _Records, sites, complete: bool) -> None:
        comparison = self._comparison(records, (), session_complete=complete)
        baseline = self._baseline(records, sites, 'alpha', comparison)
        if complete:
            assert baseline == census.LaneBaseline(frozenset())
        else:
            assert isinstance(baseline, census.NotYet)

    def test_a_lane_entrys_failing_set_is_its_own_newest_pass_at_the_head(self, records: _Records, sites) -> None:
        comparison = self._comparison(records, ())
        entry = 'cost-class-off-gate-shared'
        records.lane_pass(entry, AUDIT_AT - timedelta(hours=2), failures=('tests/test_old.py::test_o',))
        records.lane_pass(entry, AUDIT_AT, failures=('tests/test_s.py::test_s[1]',))
        records.lane_pass(entry, AUDIT_AT + timedelta(hours=1), head='b' * 40, failures=('tests/test_other.py::t',))
        assert self._baseline(records, sites, entry, comparison) == census.LaneBaseline(frozenset({'tests/test_s.py::test_s[1]'}))

    @pytest.mark.parametrize(
        'settings',
        [
            None,
            {'detect': False},
            {'session_complete': False},
            {'ended_by': EndedBy.TIMEOUT},
            {'head': 'b' * 40},
        ],
    )
    def test_a_lane_entry_with_no_complete_pass_at_the_head_is_not_yet(self, records: _Records, sites, settings) -> None:
        comparison = self._comparison(records, ())
        entry = 'cost-class-off-gate-shared'
        if settings is not None:
            records.lane_pass(entry, AUDIT_AT, **settings)
        baseline = self._baseline(records, sites, entry, comparison)
        assert isinstance(baseline, census.NotYet)
        assert baseline.reason


BOTH = census.Switches.BOTH
WD_ALONE = census.Switches.alone(WD)
HG_ALONE = census.Switches.alone(HG)
NEITHER = census.Switches.NEITHER


class _FakeRunner:
    """Answers each (site name, switches, whole-or-narrowed) run from *answers*, recording every call.

    An answer is the set of tests failing in that run, or None for a run that did not complete;
    a narrowed run reports only the asked tests among them. An unanswered run completes clean.
    """

    def __init__(self, answers: dict[tuple[str, census.Switches, bool], frozenset[str] | None] | None = None) -> None:
        self.answers = answers or {}
        self.calls: list[tuple[str, census.Switches, tuple[str, ...] | None]] = []

    async def run(self, site: census.Site, switches: census.Switches, tests: tuple[str, ...] | None) -> census.SiteRun:
        self.calls.append((site.name, switches, tests))
        failing = self.answers.get((site.name, switches, tests is None), frozenset())
        if failing is None:
            return census.SiteRun(completed=False, failing=frozenset(), why='timed out')
        return census.SiteRun(completed=True, failing=failing if tests is None else failing & frozenset(tests))



@pytest.fixture
def alpha(tmp_path: Path) -> census.Site:
    return _site(census.census_sites(_project(tmp_path / 'tree').config()), 'alpha')


@pytest.fixture
def entry(tmp_path: Path) -> census.Site:
    return _site(census.census_sites(_project(tmp_path / 'tree').config()), ENTRY)


def _measure(
    site: census.Site, runner: _FakeRunner, comparison: census.Comparison | census.NotYet | None = None,
) -> census.SiteOutcome:
    return asyncio.run(census.measure_site(site, comparison or census.PlainRerun(), runner))


def _answers(site: str = 'alpha', **by_run: frozenset[str] | None) -> dict[tuple[str, census.Switches, bool], frozenset[str] | None]:
    keys = {
        'whole': (BOTH, True), 'plain': (NEITHER, False), 'rerun': (BOTH, False),
        'wd': (WD_ALONE, False), 'hg': (HG_ALONE, False),
    }
    return {(site, *keys[name]): answer for name, answer in by_run.items()}


class TestSwitches:
    def test_every_switches_value_sets_both_variables_explicitly(self) -> None:
        assert BOTH.env == {TEMP_WORKDIR_ENV: '1', EMPTY_HOME_ENV: '1'}
        assert WD_ALONE.env == {TEMP_WORKDIR_ENV: '1', EMPTY_HOME_ENV: '0'}
        assert HG_ALONE.env == {TEMP_WORKDIR_ENV: '0', EMPTY_HOME_ENV: '1'}
        assert NEITHER.env == {TEMP_WORKDIR_ENV: '0', EMPTY_HOME_ENV: '0'}


class TestMeasureSite:
    def test_a_test_that_passes_its_rerun_is_a_flake_and_not_counted(self, alpha) -> None:
        runner = _FakeRunner(_answers(whole=frozenset({'A'}), plain=frozenset(), rerun=frozenset()))
        outcome = _measure(alpha, runner)
        assert outcome.flakes == ('A',)
        assert outcome.failing_plain == ()
        assert outcome.failing == {WD: (), HG: ()}
        assert outcome.not_yet is None
        assert runner.calls == [('alpha', BOTH, None), ('alpha', NEITHER, ('A',)), ('alpha', BOTH, ('A',))]

    def test_a_test_failing_with_both_on_and_passing_plain_is_counted(self, alpha) -> None:
        runner = _FakeRunner(
            _answers(whole=frozenset({'B'}), plain=frozenset(), rerun=frozenset({'B'}), wd=frozenset({'B'}), hg=frozenset()),
        )
        outcome = _measure(alpha, runner)
        assert outcome.failing == {WD: ('B',), HG: ()}
        assert outcome.flakes == ()

    def test_a_confirmed_test_passing_each_alone_counts_against_both(self, alpha) -> None:
        runner = _FakeRunner(_answers(whole=frozenset({'C'}), rerun=frozenset({'C'}), wd=frozenset(), hg=frozenset()))
        assert _measure(alpha, runner).failing == {WD: ('C',), HG: ('C',)}

    def test_a_test_failing_plain_too_is_named_apart_and_counted_against_neither(self, alpha) -> None:
        runner = _FakeRunner(
            _answers(whole=frozenset({'D', 'B'}), plain=frozenset({'D'}), rerun=frozenset({'B'}), wd=frozenset({'B'})),
        )
        outcome = _measure(alpha, runner)
        assert outcome.failing == {WD: ('B',), HG: ()}
        assert outcome.failing_plain == ('D',)
        assert outcome.flakes == ()
        assert all('D' not in (call[2] or ()) for call in runner.calls[2:])

    def test_when_every_failure_fails_plain_too_nothing_more_runs(self, alpha) -> None:
        runner = _FakeRunner(_answers(whole=frozenset({'D'}), plain=frozenset({'D'})))
        outcome = _measure(alpha, runner)
        assert outcome.failing_plain == ('D',)
        assert outcome.failing == {WD: (), HG: ()}
        assert len(runner.calls) == 2

    def test_a_plain_rerun_that_does_not_complete_is_not_yet(self, alpha) -> None:
        runner = _FakeRunner(_answers(whole=frozenset({'B'}), plain=None))
        outcome = _measure(alpha, runner)
        assert outcome.not_yet is not None and 'timed out' in outcome.not_yet
        assert outcome.failing == {WD: (), HG: ()}
        assert outcome.failing_plain == ()
        assert outcome.flakes == ()
        assert len(runner.calls) == 2

    def test_a_whole_run_that_does_not_complete_is_not_yet(self, alpha) -> None:
        runner = _FakeRunner(_answers(whole=None))
        outcome = _measure(alpha, runner)
        assert outcome.not_yet is not None and 'timed out' in outcome.not_yet
        assert outcome.failing == {WD: (), HG: ()}
        assert len(runner.calls) == 1

    def test_a_rerun_that_does_not_complete_is_not_yet(self, alpha) -> None:
        runner = _FakeRunner(_answers(whole=frozenset({'B'}), plain=frozenset(), rerun=None))
        outcome = _measure(alpha, runner)
        assert outcome.not_yet is not None
        assert outcome.failing == {WD: (), HG: ()}
        assert outcome.flakes == ()
        assert len(runner.calls) == 3

    def test_an_alone_run_that_does_not_complete_counts_the_confirmed_tests(self, alpha) -> None:
        runner = _FakeRunner(
            _answers(whole=frozenset({'B', 'E'}), plain=frozenset(), rerun=frozenset({'B', 'E'}), wd=frozenset({'B'}), hg=None),
        )
        outcome = _measure(alpha, runner)
        assert outcome.failing == {WD: ('B',), HG: ('B', 'E')}

    def test_a_not_yet_baseline_is_never_run(self, alpha) -> None:
        runner = _FakeRunner()
        outcome = _measure(alpha, runner, census.NotYet('its lane pass did not complete'))
        assert outcome.not_yet == 'its lane pass did not complete'
        assert runner.calls == []

    def test_the_runner_sees_the_site_then_the_candidates_then_the_confirmed(self, alpha) -> None:
        runner = _FakeRunner(_answers(whole=frozenset({'A', 'B', 'D'}), plain=frozenset({'D'}), rerun=frozenset({'B'})))
        _measure(alpha, runner)
        assert runner.calls == [
            ('alpha', BOTH, None),
            ('alpha', NEITHER, ('A', 'B', 'D')),
            ('alpha', BOTH, ('A', 'B')),
            ('alpha', WD_ALONE, ('B',)),
            ('alpha', HG_ALONE, ('B',)),
        ]

    def test_no_candidate_means_one_run(self, alpha) -> None:
        runner = _FakeRunner()
        assert _measure(alpha, runner) == census.SiteOutcome(failing={WD: (), HG: ()})
        assert len(runner.calls) == 1

    def test_a_lane_entrys_baseline_failure_is_named_apart_and_never_rerun(self, entry) -> None:
        runner = _FakeRunner(
            _answers(ENTRY, whole=frozenset({'D', 'B'}), rerun=frozenset({'B'}), wd=frozenset({'B'})),
        )
        outcome = _measure(entry, runner, census.LaneBaseline(frozenset({'D'})))
        assert outcome.failing == {WD: ('B',), HG: ()}
        assert outcome.failing_plain == ('D',)
        assert all(call[1] != NEITHER for call in runner.calls)
        assert all(call[2] is None or 'D' not in call[2] for call in runner.calls)


class _RecordingFiler:
    """Records each filing call and answers it as filed nothing, or raises *raises*."""

    def __init__(self, raises: Exception | None = None) -> None:
        self.raises = raises
        self.calls: list[tuple[tuple[DefectRow, ...], int, float, FilingRun]] = []

    async def __call__(self, rows, cap: int, since_last_filing_hours: float, run: FilingRun) -> Filed:
        self.calls.append((tuple(rows), cap, since_last_filing_hours, run))
        if self.raises is not None:
            raise self.raises
        return Filed(outcomes=(), server_answered=True, lookup_failure=None, submitted=0)


SWITCH_TEST = 'tests/repo_guards/test_test_working_directory_is_temp.py'
ENTRY_CWD = 'shared'


class _Census:
    """One census setting: a project tree, its main checkout's records, and recording fakes at every process seam."""

    def __init__(
        self,
        tmp_path: Path,
        answers=None,
        *,
        provisioned: bool = True,
        modules: dict[str, str] | None = None,
        entries: list[dict[str, object]] | None = None,
    ) -> None:
        self.project = Project(
            tmp_path / 'tree',
            {'alpha': 'pytest a', 'beta': 'pytest b'} if modules is None else modules,
            [lane_entry(ENTRY, ENTRY_CWD), lane_entry('warm-lane-bash')] if entries is None else entries,
        )
        self.records = _Records(tmp_path / 'main')
        self.runner = _FakeRunner(answers)
        self.filer = _RecordingFiler()
        self.provisioned = provisioned
        self.provisions = 0

    async def provision(self) -> bool:
        self.provisions += 1
        return self.provisioned

    def inputs(self) -> census.CensusInputs:
        return census.CensusInputs(
            tree=self.project.root, main_checkout=self.records.main, config=self.project.config(), stores=self.records.stores,
        )

    def seams(self) -> census.CensusSeams:
        return census.CensusSeams(runner=self.runner, provision=self.provision, filer=self.filer, head=lambda: HEAD)

    def run(self, now: datetime = LATER, every_hours: float = 24.0) -> int:
        return asyncio.run(census.run_census(self.inputs(), self.seams(), every_hours, now))


def _row46_census(tmp_path: Path) -> _Census:
    answers = {
        ('alpha', BOTH, True): frozenset({'tests/test_a.py::test_flake', 'tests/test_a.py::test_cwd', 'tests/test_a.py::test_old'}),
        ('alpha', BOTH, False): frozenset({'tests/test_a.py::test_cwd'}),
        ('alpha', WD_ALONE, False): frozenset({'tests/test_a.py::test_cwd'}),
        (ENTRY, BOTH, True): frozenset(),
    }
    setting = _Census(tmp_path, answers)
    setting.records.audit_pass(AUDIT_AT, failures=('alpha::tests/test_a.py::test_old',))
    setting.records.pass_record(AUDIT_AT + timedelta(minutes=1), modules={'alpha': True, 'beta': False})
    setting.records.lane_pass(ENTRY, AUDIT_AT)
    return setting


class TestRunCensus:
    def test_row_46_end_to_end(self, tmp_path: Path, capsys) -> None:
        setting = _row46_census(tmp_path)
        assert setting.run() == 0
        record = setting.records.census.newest()
        assert record is not None
        result = record.dispatcher
        assert result.head == HEAD
        assert result.taken_at == LATER
        assert result.failing[WD] == {'alpha': ('tests/test_a.py::test_cwd',)}
        assert result.failing[HG] == {}
        assert [site for site, _ in result.not_yet] == ['beta']
        assert result.flakes == (('alpha', 'tests/test_a.py::test_flake'),)
        assert record.hosts == {}
        assert setting.provisions == 1
        assert {call[0] for call in setting.runner.calls} == {'alpha', ENTRY}

    def test_a_census_that_is_not_due_measures_nothing(self, tmp_path: Path) -> None:
        setting = _row46_census(tmp_path)
        setting.records.census.write(_record(_result(taken_at=LATER - timedelta(hours=1))))
        assert setting.run() == 0
        assert setting.runner.calls == []
        assert setting.provisions == 0
        assert setting.filer.calls == []
        assert len(list(setting.records.census.root.glob('census-*.json'))) == 1

    @pytest.mark.parametrize('holds', [True, False])
    def test_the_switch_flag_follows_the_tree(self, tmp_path: Path, holds: bool) -> None:
        setting = _row46_census(tmp_path)
        if holds:
            guard = setting.project.root / SWITCH_TEST
            guard.parent.mkdir(parents=True)
            guard.write_text('')
        assert setting.run() == 0
        record = setting.records.census.newest()
        assert record is not None
        assert record.dispatcher.holds_working_directory_switch is holds

    def test_the_output_names_everything_and_the_lane_parses_no_failure(self, tmp_path: Path, capsys) -> None:
        setting = _row46_census(tmp_path)
        assert setting.run() == 0
        out = capsys.readouterr().out
        assert out.splitlines()
        assert all(line.startswith('# ') for line in out.splitlines())
        assert parse_pytest_failures(out) == ()
        assert unlinked('tests/test_a.py::test_cwd') in out
        assert unlinked('tests/test_a.py::test_flake') in out
        assert 'beta' in out

    def test_a_site_whose_measurement_raises_is_not_yet_and_the_others_are_recorded(self, tmp_path: Path, capsys) -> None:
        setting = _row46_census(tmp_path)
        measured = setting.runner.run

        async def raising_for_alpha(site, switches, tests):
            if site.name == 'alpha':
                raise OSError('no space left for the log directory')
            return await measured(site, switches, tests)

        setting.runner.run = raising_for_alpha
        assert setting.run() == 0
        record = setting.records.census.newest()
        assert record is not None
        not_yet = dict(record.dispatcher.not_yet)
        assert 'OSError' in not_yet['alpha']
        assert 'no space left for the log directory' in not_yet['alpha']
        assert ENTRY not in not_yet
        assert all(line.startswith('# ') for line in capsys.readouterr().out.splitlines())

    def test_a_failed_provision_cannot_run(self, tmp_path: Path) -> None:
        setting = _row46_census(tmp_path)
        setting.provisioned = False
        assert setting.run() == EXIT_ERROR
        assert setting.records.census.newest() is None
        assert setting.runner.calls == []

    def test_a_config_with_no_module_cannot_run(self, tmp_path: Path, capsys) -> None:
        setting = _Census(tmp_path, modules={})
        setting.records.audit_pass(AUDIT_AT)
        assert setting.run() == EXIT_ERROR
        assert setting.records.census.newest() is None
        assert 'no module' in capsys.readouterr().out

    def test_an_unwritable_census_root_cannot_run(self, tmp_path: Path) -> None:
        setting = _row46_census(tmp_path)
        root = setting.records.census.root
        root.parent.mkdir(parents=True)
        root.write_text('not a directory')
        assert setting.run() == EXIT_ERROR
        assert setting.filer.calls == []


ROOT_ENTRY = 'cost-class-off-gate-scripts'
PARAM_1 = 'tests/test_x.py::TestA::test_b[1]'
PARAM_2 = 'tests/test_x.py::TestA::test_b[2]'
ENTRY_TEST = 'tests/test_s.py::test_s'
ROOT_TEST = 'scripts/tests/test_r.py::test_r'
PREVIOUS_AT = LATER - timedelta(hours=25)


def _filing_census(tmp_path: Path, previous: dict[census.Variable, dict[str, tuple[str, ...]]], answers=None) -> _Census:
    default = {
        ('orchestrator', BOTH, True): frozenset({PARAM_1, PARAM_2}),
        ('orchestrator', BOTH, False): frozenset({PARAM_1, PARAM_2}),
        ('orchestrator', WD_ALONE, False): frozenset({PARAM_1, PARAM_2}),
        (ENTRY, BOTH, True): frozenset({ENTRY_TEST}),
        (ENTRY, BOTH, False): frozenset({ENTRY_TEST}),
        (ENTRY, WD_ALONE, False): frozenset({ENTRY_TEST}),
        (ROOT_ENTRY, BOTH, True): frozenset({ROOT_TEST}),
        (ROOT_ENTRY, BOTH, False): frozenset({ROOT_TEST}),
        (ROOT_ENTRY, WD_ALONE, False): frozenset({ROOT_TEST}),
    }
    setting = _Census(
        tmp_path,
        default if answers is None else answers,
        modules={'orchestrator': 'pytest o'},
        entries=[lane_entry(ENTRY, ENTRY_CWD), lane_entry(ROOT_ENTRY, '.')],
    )
    test_file = setting.project.root / 'orchestrator' / 'tests' / 'test_x.py'
    test_file.parent.mkdir(parents=True)
    test_file.write_text('')
    setting.records.audit_pass(AUDIT_AT)
    setting.records.lane_pass(ENTRY, AUDIT_AT)
    setting.records.lane_pass(ROOT_ENTRY, AUDIT_AT)
    setting.records.census.write(_record(_result(taken_at=PREVIOUS_AT, failing=previous)))
    return setting


ALL_PREVIOUS = {
    WD: {'orchestrator': (PARAM_1, PARAM_2), ENTRY: (ENTRY_TEST,), ROOT_ENTRY: (ROOT_TEST,)},
}


class TestFiling:
    def test_a_test_failing_in_two_censuses_running_is_one_row_per_function(self, tmp_path: Path) -> None:
        setting = _filing_census(tmp_path, ALL_PREVIOUS)
        assert setting.run() == 0
        [(rows, cap, hours, run)] = setting.filer.calls
        by_anchor = {row.site.anchor: row for row in rows}
        assert set(by_anchor) == {
            'orchestrator/tests/test_x.py::TestA.test_b',
            'shared/tests/test_s.py::test_s',
            'scripts/tests/test_r.py::test_r',
        }
        module_row = by_anchor['orchestrator/tests/test_x.py::TestA.test_b']
        assert module_row.table is DefectTable.CENSUS_WORKING_DIRECTORY
        assert module_row.table.instrument is Instrument.CENSUS
        assert module_row.tests == (PARAM_1, PARAM_2)
        assert module_row.seconds == 0.0
        assert all(row.table is DefectTable.CENSUS_WORKING_DIRECTORY for row in rows)
        assert cap == census.FILING_CAP == 10
        assert hours == census.FILING_INTERVAL_HOURS == 24
        assert run.project_root == setting.records.main
        assert run.instrument is Instrument.CENSUS
        assert run.at == LATER
        newest = setting.records.census.newest()
        assert newest is not None and run.run_id == newest.census_id

    def test_a_rows_statement_says_both_variables_were_on_and_what_it_was_compared_against(self, tmp_path: Path) -> None:
        setting = _filing_census(tmp_path, ALL_PREVIOUS)
        previous = setting.records.census.newest()
        assert setting.run() == 0
        current = setting.records.census.newest()
        assert previous is not None and current is not None
        [(rows, _, _, _)] = setting.filer.calls
        by_anchor = {row.site.anchor: row.statement for row in rows}
        module_statement = by_anchor['orchestrator/tests/test_x.py::TestA.test_b']
        for part in (f'{TEMP_WORKDIR_ENV}=1', f'{EMPTY_HOME_ENV}=1', str(WD), AUDIT_COMMAND, previous.census_id, current.census_id):
            assert part in module_statement
        entry_statement = by_anchor['shared/tests/test_s.py::test_s']
        assert ENTRY in entry_statement
        assert AUDIT_COMMAND not in entry_statement

    @pytest.mark.parametrize(
        'previous',
        [
            {},
            {HG: {'orchestrator': (PARAM_1, PARAM_2), ENTRY: (ENTRY_TEST,), ROOT_ENTRY: (ROOT_TEST,)}},
            {WD: {'beta': (PARAM_1,), ENTRY: ('tests/test_s.py::other',)}},
        ],
    )
    def test_a_test_failing_only_now_or_elsewhere_last_time_is_not_filed(self, tmp_path: Path, previous) -> None:
        setting = _filing_census(tmp_path, previous)
        assert setting.run() == 0
        [(rows, _, _, _)] = setting.filer.calls
        assert rows == ()

    def test_a_site_not_yet_last_time_is_not_filed(self, tmp_path: Path) -> None:
        setting = _filing_census(tmp_path, {})
        setting.records.census.write(_record(_result(taken_at=PREVIOUS_AT, not_yet=(('orchestrator', 'timed out'),))))
        assert setting.run() == 0
        [(rows, _, _, _)] = setting.filer.calls
        assert rows == ()

    def test_the_filer_is_called_with_no_rows_when_nothing_qualifies(self, tmp_path: Path) -> None:
        setting = _filing_census(tmp_path, ALL_PREVIOUS, answers={})
        assert setting.run() == 0
        assert len(setting.filer.calls) == 1
        assert setting.filer.calls[0][0] == ()

    @pytest.mark.parametrize(
        'raised',
        [FilingInProgress(Path('/tmp/x.lock')), RunRecordUnreadable(Path('/tmp/x.json'), 'bad json')],
    )
    def test_a_filer_refusal_is_printed_and_the_census_still_succeeds(self, tmp_path: Path, capsys, raised) -> None:
        setting = _filing_census(tmp_path, ALL_PREVIOUS)
        setting.filer.raises = raised
        assert setting.run() == 0
        out = capsys.readouterr().out
        assert unlinked(str(raised)) in out
        assert all(line.startswith('# ') for line in out.splitlines())
        newest = setting.records.census.newest()
        assert newest is not None and newest.dispatcher.taken_at == LATER

    def test_a_test_id_that_cannot_be_an_anchor_is_printed_and_the_rest_filed(self, tmp_path: Path, capsys) -> None:
        missing = 'tests/test_gone.py::test_g'
        answers = {
            ('orchestrator', BOTH, True): frozenset({PARAM_1, missing}),
            ('orchestrator', BOTH, False): frozenset({PARAM_1, missing}),
            ('orchestrator', WD_ALONE, False): frozenset({PARAM_1, missing}),
        }
        setting = _filing_census(tmp_path, {WD: {'orchestrator': (PARAM_1, missing)}}, answers=answers)
        assert setting.run() == 0
        [(rows, _, _, _)] = setting.filer.calls
        assert [row.site.anchor for row in rows] == ['orchestrator/tests/test_x.py::TestA.test_b']
        out = capsys.readouterr().out
        assert 'not filed' in out
        assert unlinked(missing) in out


_STUB = """
import json, os, pathlib, sys
here = pathlib.Path(sys.argv[1])
names = ('DF_TEST_TEMP_WORKDIR', 'DF_TEST_EMPTY_HOME', 'DF_VERIFY_ROLE')
(here / 'env.json').write_text(json.dumps({name: os.environ.get(name) for name in names}))
(here / 'cwd.txt').write_text(os.getcwd())
sys.stdout.write((here / 'output.txt').read_text())
sys.exit(int((here / 'rc').read_text()))
"""

_FAILED_OUTPUT = 'FAILED tests/test_a.py::test_x - AssertionError: boom\n== 1 failed in 0.1s ==\n'


def _stub_dir(tmp_path: Path, name: str, output: str = _FAILED_OUTPUT, rc: int = 1) -> tuple[Path, str]:
    """A directory holding the stub's answer, and the command that runs the stub on it."""
    script = tmp_path / 'stub_session.py'
    script.write_text(_STUB)
    directory = tmp_path / 'stubs' / name
    directory.mkdir(parents=True)
    (directory / 'output.txt').write_text(output)
    (directory / 'rc').write_text(str(rc))
    return directory, f'{sys.executable} {script} {directory}'


_PYTEST_STUB = """#!{python}
import json, pathlib, sys
here = pathlib.Path({here!r})
(here / 'argv.json').write_text(json.dumps(sys.argv[1:]))
sys.stdout.write((here / 'output.txt').read_text())
sys.exit(int((here / 'rc').read_text()))
"""


def _pytest_on_path(tmp_path: Path, monkeypatch, output: str, rc: int = 1) -> Path:
    """A stub `pytest` first on PATH, so a command naming bare pytest narrows; returns where it records its argv."""
    here = tmp_path / 'stubs' / 'pytest'
    here.mkdir(parents=True)
    (here / 'output.txt').write_text(output)
    (here / 'rc').write_text(str(rc))
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    stub = bin_dir / 'pytest'
    stub.write_text(_PYTEST_STUB.format(python=sys.executable, here=str(here)))
    stub.chmod(0o755)
    monkeypatch.setenv('PATH', f'{bin_dir}:{Path(sys.executable).parent.parent}:/usr/bin:/bin')
    return here


def _argv(here: Path) -> list[str]:
    return json.loads((here / 'argv.json').read_text())


def _real_runner(project: Project, tmp_path: Path) -> census.RealSuiteRunner:
    log_dir = tmp_path / 'logs'
    log_dir.mkdir()
    return census.RealSuiteRunner(project.root, project.config(), log_dir)


TEST_X = 'tests/test_a.py::test_x'


class TestRealSuiteRunner:
    @pytest.mark.medium
    def test_a_module_run_carries_exactly_the_switches_and_parses_the_failure(self, tmp_path: Path) -> None:
        stub, command = _stub_dir(tmp_path, 'alpha')
        project = Project(tmp_path / 'tree', {'alpha': command}, [])
        runner = _real_runner(project, tmp_path)
        site = _site(census.census_sites(project.config()), 'alpha')
        for switches in (BOTH, NEITHER, WD_ALONE, HG_ALONE):
            run = asyncio.run(runner.run(site, switches, None))
            assert run.completed, run.why
            assert run.failing == frozenset({TEST_X})
            seen = json.loads((stub / 'env.json').read_text())
            assert {name: seen[name] for name in switches.env} == switches.env

    @pytest.mark.medium
    def test_a_module_run_that_reaches_no_verdict_is_incomplete(self, tmp_path: Path) -> None:
        _, command = _stub_dir(tmp_path, 'alpha', output='Traceback: collection blew up\n', rc=2)
        project = Project(tmp_path / 'tree', {'alpha': command}, [])
        run = asyncio.run(_real_runner(project, tmp_path).run(_site(census.census_sites(project.config()), 'alpha'), BOTH, None))
        assert not run.completed
        assert run.why

    @pytest.mark.medium
    def test_a_narrowed_module_run_names_its_failure_as_the_whole_run_does(self, tmp_path: Path, monkeypatch) -> None:
        stub = _pytest_on_path(tmp_path, monkeypatch, f'FAILED alpha/{TEST_X} - AssertionError: boom\n== 1 failed in 0.1s ==\n')
        project = Project(tmp_path / 'tree', {'alpha': 'pytest tests'}, [])
        (project.root / 'alpha' / 'tests').mkdir()
        (project.root / 'alpha' / 'tests' / 'test_a.py').touch()
        site = _site(census.census_sites(project.config()), 'alpha')
        run = asyncio.run(_real_runner(project, tmp_path).run(site, BOTH, (TEST_X,)))
        assert run.completed, run.why
        assert run.failing == frozenset({TEST_X})
        assert f'alpha/{TEST_X}' in _argv(stub)
        assert 'tests' not in _argv(stub)

    def test_a_narrowed_module_id_naming_no_file_is_incomplete(self, tmp_path: Path) -> None:
        project = Project(tmp_path / 'tree', {'alpha': 'pytest tests'}, [])
        site = _site(census.census_sites(project.config()), 'alpha')
        run = asyncio.run(_real_runner(project, tmp_path).run(site, BOTH, ('tests/test_gone.py::test_g',)))
        assert not run.completed
        assert 'tests/test_gone.py::test_g' in run.why

    @pytest.mark.medium
    def test_a_narrowable_lane_entry_runs_the_lanes_serial_confirm_form(self, tmp_path: Path, monkeypatch) -> None:
        stub = _pytest_on_path(tmp_path, monkeypatch, f'FAILED {TEST_X} - AssertionError: boom\n== 1 failed in 0.1s ==\n')
        project = Project(tmp_path / 'tree', {'alpha': 'pytest a'}, [lane_entry(ENTRY, 'sub', command='pytest tests/')])
        (project.root / 'sub').mkdir()
        site = _site(census.census_sites(project.config()), ENTRY)
        run = asyncio.run(_real_runner(project, tmp_path).run(site, BOTH, (TEST_X,)))
        assert run.completed, run.why
        assert run.failing == frozenset({TEST_X})
        argv = _argv(stub)
        assert TEST_X in argv
        assert '--junitxml' in argv
        assert 'tests/' not in argv

    @pytest.mark.medium
    def test_a_lane_entry_that_cannot_narrow_runs_whole_and_answers_only_for_the_asked(self, tmp_path: Path) -> None:
        output = f'FAILED {TEST_X} - boom\nFAILED tests/test_a.py::test_unasked - boom\n== 2 failed in 0.1s ==\n'
        _, command = _stub_dir(tmp_path, 'entry', output=output)
        project = Project(tmp_path / 'tree', {'alpha': 'pytest a'}, [lane_entry(ENTRY, '.', command=command)])
        site = _site(census.census_sites(project.config()), ENTRY)
        run = asyncio.run(_real_runner(project, tmp_path).run(site, BOTH, (TEST_X, 'tests/test_a.py::test_y')))
        assert run.completed, run.why
        assert run.failing == frozenset({TEST_X})

    def test_a_narrowed_run_of_no_test_is_refused(self, tmp_path: Path) -> None:
        project = Project(tmp_path / 'tree', {'alpha': 'pytest tests'}, [])
        site = _site(census.census_sites(project.config()), 'alpha')
        with pytest.raises(census.NothingToNarrowTo, match='alpha'):
            asyncio.run(_real_runner(project, tmp_path).run(site, BOTH, ()))

    @pytest.mark.medium
    def test_a_lane_entry_runs_in_its_cwd_without_the_verify_role(self, tmp_path: Path, monkeypatch) -> None:
        monkeypatch.delenv('DF_VERIFY_ROLE', raising=False)
        stub, command = _stub_dir(tmp_path, 'entry')
        project = Project(tmp_path / 'tree', {'alpha': 'pytest a'}, [lane_entry(ENTRY, 'sub', command=command)])
        (project.root / 'sub').mkdir()
        runner = _real_runner(project, tmp_path)
        site = _site(census.census_sites(project.config()), ENTRY)
        for switches in (BOTH, HG_ALONE):
            run = asyncio.run(runner.run(site, switches, None))
            assert run.completed, run.why
            assert run.failing == frozenset({TEST_X})
            seen = json.loads((stub / 'env.json').read_text())
            assert {name: seen[name] for name in switches.env} == switches.env
            assert seen['DF_VERIFY_ROLE'] is None
        assert Path((stub / 'cwd.txt').read_text()) == project.root / 'sub'


class TestMain:
    def test_check_reads_the_main_checkouts_census_and_the_runner_roster(self, tmp_path: Path, capsys) -> None:
        project = main_checkout(tmp_path)
        store = census.CensusStore.of(project.root)
        store.write(_record(_result(taken_at=datetime.now(UTC) - timedelta(hours=1))))
        assert census.main(['--check', 'working-directory', '--config', str(project.config_path)]) == 0
        assert json.loads(capsys.readouterr().out.splitlines()[-1])['verdict'] == 'pass'

    def test_check_requires_each_enabled_verify_runner(self, tmp_path: Path, capsys) -> None:
        runners = [
            {'name': 'laptop', 'ssh_host': 'laptop', 'git_remote': 'laptop', 'enabled': True, 'df_checkout_path': '/srv/df'},
            {'name': 'spare', 'ssh_host': 'spare', 'git_remote': 'spare', 'enabled': False},
        ]
        project = main_checkout(tmp_path, verify_runners=runners)
        census.CensusStore.of(project.root).write(_record(_result(taken_at=datetime.now(UTC) - timedelta(hours=1))))
        assert census.main(['--check', 'home-and-git', '--config', str(project.config_path)]) == 75
        lines = capsys.readouterr().out.splitlines()
        assert len(lines) == 2
        assert 'laptop' in lines[0]

    def test_a_census_of_a_tree_in_no_checkout_cannot_run(self, tmp_path: Path, capsys) -> None:
        project = Project(tmp_path / 'loose', {'alpha': 'pytest a'}, [])
        assert census.main(['--every-hours', '24', '--config', str(project.config_path)]) == EXIT_ERROR
        out = capsys.readouterr().out
        assert 'main checkout' in out
        assert all(line.startswith('# ') for line in out.splitlines())

    @pytest.mark.medium
    def test_a_census_with_no_audit_pass_at_the_head_waits_and_opens_no_run_directory(self, tmp_path: Path, capsys) -> None:
        project = committed_checkout(tmp_path)
        assert census.main(['--every-hours', '24', '--config', str(project.config_path)]) == 0
        note = census.CensusStore.of(project.root).waiting()
        assert note is not None
        assert AUDIT_COMMAND in note.reason
        store = observation_store.store_of(project.root)
        assert isinstance(store, ObservationStore)
        assert not store.root.exists() or not any(store.root.iterdir())
        assert all(line.startswith('# ') for line in capsys.readouterr().out.splitlines())

    @pytest.mark.parametrize(
        'argv',
        [
            ['--every-hours', '24', '--check', 'working-directory'],
            [],
            ['--check', 'nothing'],
        ],
    )
    def test_usage_errors_exit_1(self, argv: list[str]) -> None:
        with pytest.raises(SystemExit) as caught:
            census.main(argv)
        assert caught.value.code == EXIT_ERROR == 1


def test_a_multi_line_message_is_a_comment_on_every_line(capsys) -> None:
    census.say('first line\nsecond::line')
    assert capsys.readouterr().out.splitlines() == ['# first line', '# second:line']
