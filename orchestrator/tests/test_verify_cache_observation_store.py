"""The verify cache's observation store: the pass record, where a run's logs go, and why no store failure reaches the audit."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from _git_checkouts import main_checkout_with_lane
from shared.project_layout import orchestrator_data_dir

from orchestrator.offline_lane_records import EndedBy
from orchestrator.verify_cache.observation_store import (
    OBSERVE_RUN_PASS_PREFIX,
    RECORD_FORMAT,
    RETENTION,
    STORE_DIRNAME,
    CpuTimes,
    MalformedPassRecord,
    ModuleNotRun,
    ModulePass,
    NotRunReason,
    ObservationStore,
    Observed,
    PassObservation,
    PassRecord,
    PassRun,
    PassStart,
    PlainPass,
    Pruned,
    RunDirectory,
    SecondRun,
    Shim,
    ShimBuilt,
    ShimNotBuilt,
    StoredPass,
    StoreMissing,
    TestRef,
    Unusable,
    Usable,
    Writer,
    observation_dir,
    observed_usability,
    open_run_directory,
    store_of,
    usability,
)

pytestmark = pytest.mark.medium

_STARTED = datetime(2026, 12, 9, 3, 0, tzinfo=UTC)


def _record(started_at: datetime = _STARTED, head: str = 'a' * 40) -> PassRecord:
    return PassRecord(
        head,
        Observed.NO,
        started_at,
        (
            ModulePass('alpha', CpuTimes(1.5, 0.25), EndedBy.EXIT, True),
            ModulePass('tests/scripts', CpuTimes(0.0, 0.0), EndedBy.SIGNAL, False),
        ),
    )


@pytest.fixture
def store(tmp_path: Path) -> ObservationStore:
    return ObservationStore(tmp_path / 'store')


def _written(store: ObservationStore, record: PassRecord) -> Path:
    run_dir = store.new_run_directory(record.started_at)
    store.write_record(run_dir, record)
    return run_dir


def _record_file(run_dir: Path) -> Path:
    [path] = run_dir.glob('*.json')
    return path


class TestRunDirectories:
    def test_a_written_record_reads_back_equal(self, store: ObservationStore) -> None:
        record = _record()
        _written(store, record)
        assert store.records() == (record,)

    def test_records_come_back_ordered_by_when_their_pass_started(self, store: ObservationStore) -> None:
        later = _record(_STARTED + timedelta(hours=1), head='b' * 40)
        earlier = _record()
        _written(store, later)
        _written(store, earlier)
        assert store.records() == (earlier, later)

    def test_a_run_directory_holding_no_record_is_skipped(self, store: ObservationStore) -> None:
        record = _record()
        _written(store, record)
        store.new_run_directory(_STARTED + timedelta(minutes=5))
        assert store.records() == (record,)

    def test_an_absent_store_holds_no_record(self, store: ObservationStore) -> None:
        assert store.records() == ()

    def test_two_runs_started_at_the_same_instant_get_their_own_directories(self, store: ObservationStore) -> None:
        first = store.new_run_directory(_STARTED)
        second = store.new_run_directory(_STARTED)
        assert first != second
        assert first.parent == store.root
        assert second.parent == store.root


def _drop_head(payload: dict) -> None:
    del payload['head']


def _add_key(payload: dict) -> None:
    payload['extra'] = 1


def _cpu_user_as_text(payload: dict) -> None:
    payload['modules'][0]['cpu_user'] = '1.5'


def _completed_as_int(payload: dict) -> None:
    payload['modules'][0]['completed'] = 1


def _unknown_end(payload: dict) -> None:
    payload['modules'][0]['ended'] = 'crashed'


def _unknown_observed(payload: dict) -> None:
    payload['observed'] = 'maybe'


def _naive_start(payload: dict) -> None:
    payload['started_at'] = '2026-12-09T03:00:00'


def _next_format(payload: dict) -> None:
    payload['format'] = RECORD_FORMAT + 1


class TestStrictDecoding:
    @pytest.mark.parametrize(
        ('corrupt', 'field_name'),
        [
            (_drop_head, 'head'),
            (_add_key, 'extra'),
            (_cpu_user_as_text, 'cpu_user'),
            (_completed_as_int, 'completed'),
            (_unknown_end, 'ended'),
            (_unknown_observed, 'observed'),
            (_naive_start, 'started_at'),
            (_next_format, 'format'),
        ],
    )
    def test_a_malformed_record_names_its_field_and_its_file(
        self, store: ObservationStore, corrupt: Callable[[dict], None], field_name: str,
    ) -> None:
        path = _record_file(_written(store, _record()))
        payload = json.loads(path.read_text())
        corrupt(payload)
        path.write_text(json.dumps(payload))
        with pytest.raises(MalformedPassRecord) as caught:
            store.records()
        assert field_name in str(caught.value)
        assert str(path) in str(caught.value)


class TestCpuTimes:
    def test_since_is_the_difference_of_user_and_of_system_time(self) -> None:
        assert CpuTimes(3.0, 1.5).since(CpuTimes(1.0, 0.5)) == CpuTimes(2.0, 1.0)

    def test_a_reaped_child_is_counted(self) -> None:
        before = CpuTimes.of_reaped_children()
        subprocess.run([sys.executable, '-c', 'pass'], check=True)
        spent = CpuTimes.of_reaped_children().since(before)
        assert spent.user + spent.system > 0


class TestStoreLocation:
    def test_a_lane_s_store_is_in_its_main_checkout_s_data_directory(self, tmp_path: Path) -> None:
        checkout, lane = main_checkout_with_lane(tmp_path)
        assert store_of(lane) == ObservationStore(orchestrator_data_dir(checkout.resolve()) / STORE_DIRNAME)

    def test_a_tree_whose_git_file_is_garbage_has_no_store_and_says_which_file(self, tmp_path: Path) -> None:
        tree = tmp_path / 'tree'
        tree.mkdir()
        (tree / '.git').write_text('not a pointer\n')
        missing = store_of(tree)
        assert isinstance(missing, StoreMissing)
        assert str(tree.resolve() / '.git') in missing.reason


def _aged(path: Path, now: datetime, age: timedelta) -> Path:
    stamp = (now - age).timestamp()
    os.utime(path, (stamp, stamp), follow_symlinks=False)
    return path


class TestPrune:
    def test_only_a_real_directory_past_retention_is_removed(self, tmp_path: Path, store: ObservationStore) -> None:
        store.root.mkdir()
        old = store.root / 'old'
        old.mkdir()
        (old / 'alpha.log').write_text('log\n')
        young = store.root / 'young'
        young.mkdir()
        plain_file = store.root / 'note.txt'
        plain_file.write_text('kept\n')
        outside = tmp_path / 'outside'
        outside.mkdir()
        link = store.root / 'link'
        link.symlink_to(outside, target_is_directory=True)
        _aged(old, _STARTED, RETENTION + timedelta(days=1))
        _aged(young, _STARTED, RETENTION - timedelta(days=1))
        for path in (plain_file, outside, link):
            _aged(path, _STARTED, RETENTION + timedelta(days=1))

        assert store.prune(_STARTED) == Pruned(removed=(old,), failed=())
        assert not old.exists()
        assert young.is_dir()
        assert plain_file.is_file()
        assert link.is_symlink()
        assert outside.is_dir()

    def test_an_absent_store_prunes_nothing(self, store: ObservationStore) -> None:
        assert store.prune(_STARTED) == Pruned(removed=(), failed=())


_MODULES = (
    ModulePass('alpha', CpuTimes(2.0, 0.5), EndedBy.EXIT, True),
    ModulePass('beta', CpuTimes(0.25, 0.125), EndedBy.TIMEOUT, False),
)


def _notes(run: RunDirectory) -> str:
    return (run.path / 'store.log').read_text()


@pytest.fixture
def system_temp(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """The system temp dir, pointed inside tmp_path so a fallback run directory never lands in the host's."""
    temp = tmp_path / 'system-temp'
    temp.mkdir()
    monkeypatch.setattr(tempfile, 'tempdir', str(temp))
    return temp


@pytest.mark.usefixtures('system_temp')
class TestOpenRunDirectory:
    def test_a_working_store_is_pruned_and_gives_a_new_empty_directory_in_it(self, store: ObservationStore) -> None:
        old = store.root / 'old'
        old.mkdir(parents=True)
        _aged(old, _STARTED, RETENTION + timedelta(days=1))
        run = open_run_directory(store, _STARTED)
        assert not old.exists()
        assert run.path.parent == store.root
        assert list(run.path.iterdir()) == []
        assert run.started_at == _STARTED

    def test_a_missing_store_falls_back_to_the_system_temp_dir_and_notes_why(self, system_temp: Path) -> None:
        run = open_run_directory(StoreMissing('no main checkout for /lane'), _STARTED)
        assert run.path.parent == system_temp
        assert 'no main checkout for /lane' in _notes(run)

    def test_a_fallback_prunes_only_the_fallback_directories_past_retention(self, system_temp: Path) -> None:
        old = open_run_directory(StoreMissing('why'), _STARTED - RETENTION - timedelta(days=1)).path
        young = open_run_directory(StoreMissing('why'), _STARTED - RETENTION + timedelta(days=1)).path
        _aged(old, _STARTED, RETENTION + timedelta(days=1))
        _aged(young, _STARTED, RETENTION - timedelta(days=1))
        foreign = _aged(Path(tempfile.mkdtemp(dir=system_temp)), _STARTED, RETENTION + timedelta(days=1))

        run = open_run_directory(StoreMissing('why'), _STARTED)

        assert not old.exists()
        assert young.is_dir()
        assert foreign.is_dir()
        assert run.path.is_dir()

    def test_an_unusable_store_falls_back_and_notes_its_root_and_the_error(
        self, tmp_path: Path, system_temp: Path, capsys: pytest.CaptureFixture[str],
    ) -> None:
        blocked = tmp_path / 'blocked'
        blocked.write_text('a file where the store root should be\n')
        run = open_run_directory(ObservationStore(blocked), _STARTED)
        assert run.path.parent == system_temp
        notes = _notes(run)
        assert str(blocked) in notes
        assert 'FileExistsError' in notes
        assert capsys.readouterr() == ('', '')


@pytest.mark.usefixtures('system_temp')
class TestRecordPass:
    def test_a_pass_on_a_working_store_records_the_tree_s_head(self, tmp_path: Path, store: ObservationStore) -> None:
        _, lane = main_checkout_with_lane(tmp_path)
        head = subprocess.run(
            ['git', 'rev-parse', 'HEAD'], cwd=lane, check=True, capture_output=True, text=True,
        ).stdout.strip()
        run = open_run_directory(store, _STARTED)
        run.record_pass(lane, Observed.NO, _MODULES)
        assert store.records() == (PassRecord(head, Observed.NO, _STARTED, _MODULES),)
        assert json.loads(_record_file(run.path).read_text())['writer'] == 'audit'

    def test_an_unreadable_head_writes_no_record_and_notes_why(
        self, tmp_path: Path, store: ObservationStore, capsys: pytest.CaptureFixture[str],
    ) -> None:
        tree = tmp_path / 'not-a-checkout'
        tree.mkdir()
        run = open_run_directory(store, _STARTED)
        run.record_pass(tree, Observed.NO, _MODULES)
        assert store.records() == ()
        notes = _notes(run)
        assert 'no pass record written' in notes
        assert str(tree) in notes
        assert capsys.readouterr() == ('', '')

    def test_a_fallback_run_writes_no_record_anywhere(self, tmp_path: Path) -> None:
        _, lane = main_checkout_with_lane(tmp_path)
        run = open_run_directory(StoreMissing('why'), _STARTED)
        run.record_pass(lane, Observed.NO, _MODULES)
        assert list(run.path.glob('*.json')) == []
        lane_store = store_of(lane)
        assert isinstance(lane_store, ObservationStore)
        assert not lane_store.root.exists()

    def test_a_note_into_a_removed_directory_is_dropped_quietly(self, store: ObservationStore) -> None:
        run = open_run_directory(store, _STARTED)
        shutil.rmtree(run.path)
        run.note('the run directory is gone')
        assert not run.path.exists()


_SHIM = ShimBuilt(Path('/store/observed-x/shim/df_child_trace_shim.so'))
_ALPHA = ModulePass('alpha', CpuTimes(2.0, 0.5), EndedBy.EXIT, True)
_BETA = ModulePass('beta', CpuTimes(1.0, 0.25), EndedBy.EXIT, True)
_SCRIPTS = ModulePass('tests/scripts', CpuTimes(0.5, 0.125), EndedBy.TIMEOUT, False)


def _observation(
    *,
    shim: Shim = _SHIM,
    left_observations: frozenset[str] = frozenset({'alpha', 'beta'}),
    second: SecondRun | None = None,
) -> PassObservation:
    return PassObservation(
        shim=shim,
        left_observations=left_observations,
        failed_only_observed=frozenset({TestRef('alpha', 'tests/test_a.py::test_one')}),
        failed_unobserved_too=frozenset({TestRef('beta', 'tests/test_b.py::test_two[x-y]')}),
        rerun_without_verdict=frozenset({TestRef('tests/scripts', 'test_s.py::test_three')}),
        no_longer_observed=frozenset({TestRef('alpha', 'tests/test_a.py::test_old'), TestRef('beta', 'tests/test_b.py::test_b')}),
        second=second,
    )


def _observed(
    modules: tuple[ModulePass, ...] = (_ALPHA, _BETA, _SCRIPTS),
    *,
    shim: Shim = _SHIM,
    not_run: tuple[ModuleNotRun, ...] = (),
    left_observations: frozenset[str] = frozenset({'alpha', 'beta'}),
    second: SecondRun | None = None,
) -> PassRecord:
    observation = _observation(shim=shim, left_observations=left_observations, second=second)
    return PassRecord('c' * 40, Observed.YES, _STARTED, modules, observation, not_run=not_run)


_SECOND = SecondRun(
    modules=(ModulePass('alpha', CpuTimes(2.5, 0.5), EndedBy.EXIT, True),),
    not_run=(ModuleNotRun('beta', NotRunReason.BUDGET),),
    left_observations=frozenset({'alpha'}),
)


def _timed(module: ModulePass, seconds: float) -> ModulePass:
    return ModulePass(module.module, module.cpu, module.ended, module.completed, wall_seconds=seconds)


_TIMED_SECOND = SecondRun(
    modules=(_timed(ModulePass('alpha', CpuTimes(2.5, 0.5), EndedBy.EXIT, True), 33.5),),
    not_run=(ModuleNotRun('beta', NotRunReason.BUDGET),),
    left_observations=frozenset({'alpha'}),
)


class TestObservedPassRecord:
    @pytest.mark.parametrize(
        'record',
        [
            _observed(),
            _observed(shim=ShimNotBuilt('no C compiler on PATH (cc, gcc, clang)')),
            _observed(not_run=(ModuleNotRun('gamma', NotRunReason.BUDGET), ModuleNotRun('delta', NotRunReason.STOPPED))),
            _observed(second=_SECOND),
            _observed(
                (_timed(_ALPHA, 30.0), _timed(_BETA, 45.0)),
                not_run=(ModuleNotRun('gamma', NotRunReason.BUDGET), ModuleNotRun('delta', NotRunReason.STOPPED)),
                second=_TIMED_SECOND,
            ),
        ],
        ids=['shim-built', 'shim-not-built', 'not-run', 'second-run', 'timed-with-record-not-run'],
    )
    def test_an_observed_record_reads_back_equal(self, store: ObservationStore, record: PassRecord) -> None:
        _written(store, record)
        assert store.records() == (record,)

    def test_a_record_is_written_at_the_current_format(self, store: ObservationStore) -> None:
        path = _record_file(_written(store, _observed()))
        assert json.loads(path.read_text())['format'] == RECORD_FORMAT == 3

    def test_an_unobserved_record_carries_no_observation(self, store: ObservationStore) -> None:
        record = _record()
        _written(store, record)
        assert store.records() == (record,)
        assert record.observation is None

    def test_a_format_1_record_from_the_audit_still_reads_as_unobserved(self, store: ObservationStore) -> None:
        run_dir = store.new_run_directory(_STARTED)
        payload = {
            'format': 1,
            'head': 'd' * 40,
            'observed': 'no',
            'started_at': '2026-12-09T03:00:00+00:00',
            'modules': [{'module': 'alpha', 'cpu_user': 1.5, 'cpu_system': 0.25, 'ended': 'exit', 'completed': True}],
        }
        (run_dir / 'pass.json').write_text(json.dumps(payload))
        assert store.records() == (
            PassRecord('d' * 40, Observed.NO, _STARTED, (ModulePass('alpha', CpuTimes(1.5, 0.25), EndedBy.EXIT, True),)),
        )
        [record] = store.records()
        assert record.writer is Writer.AUDIT
        assert record.not_run == ()


def _plain(
    modules: tuple[ModulePass, ...] = (_timed(_ALPHA, 30.0), _timed(_BETA, 45.0)),
    *,
    started_at: datetime = _STARTED,
    not_run: tuple[ModuleNotRun, ...] = (ModuleNotRun('gamma', NotRunReason.BUDGET),),
) -> PassRecord:
    return PassRecord('p' * 40, Observed.NO, started_at, modules, writer=Writer.OBSERVE_RUN, not_run=not_run)


class TestRecordFormat3:
    def test_a_plain_record_reads_back_equal(self, store: ObservationStore) -> None:
        record = _plain()
        _written(store, record)
        assert store.records() == (record,)

    def test_a_plain_record_s_file_holds_its_writer_its_not_run_and_each_module_s_wall_seconds(
        self, store: ObservationStore,
    ) -> None:
        payload = json.loads(_record_file(_written(store, _plain())).read_text())
        assert payload['format'] == 3
        assert payload['writer'] == 'observe-run'
        assert payload['not_run'] == [{'module': 'gamma', 'reason': 'budget'}]
        assert [module['wall_seconds'] for module in payload['modules']] == [30.0, 45.0]

    def test_a_module_without_wall_seconds_round_trips_as_none(self, store: ObservationStore) -> None:
        _written(store, _plain((_ALPHA,)))
        [record] = store.records()
        assert record.modules[0].wall_seconds is None


class TestRecordDefaults:
    def test_an_unobserved_record_that_does_not_say_was_written_by_the_audit(self) -> None:
        assert PassRecord('h' * 40, Observed.NO, _STARTED, (_ALPHA,)).writer is Writer.AUDIT

    def test_an_observed_record_that_does_not_say_was_written_by_observe_run(self) -> None:
        record = PassRecord('h' * 40, Observed.YES, _STARTED, (_ALPHA,), _observation())
        assert record.writer is Writer.OBSERVE_RUN

    def test_a_module_pass_that_does_not_say_has_no_wall_seconds(self) -> None:
        assert ModulePass('alpha', CpuTimes(1.0, 0.5), EndedBy.EXIT, True).wall_seconds is None

    def test_a_record_that_does_not_say_has_every_module_run(self) -> None:
        assert PassRecord('h' * 40, Observed.NO, _STARTED, (_ALPHA,)).not_run == ()

    def test_an_observed_record_written_by_the_audit_is_refused(self) -> None:
        with pytest.raises(ValueError, match='writer') as caught:
            PassRecord('h' * 40, Observed.YES, _STARTED, (_ALPHA,), _observation(), writer=Writer.AUDIT)
        assert 'audit' in str(caught.value)
        assert "'yes'" in str(caught.value)


def _format_2_module(name: str) -> dict:
    return {'module': name, 'cpu_user': 2.0, 'cpu_system': 0.5, 'ended': 'exit', 'completed': True}


def _format_2_observed() -> dict:
    flags = {name: [] for name in ('failed_only_observed', 'failed_unobserved_too', 'rerun_without_verdict', 'no_longer_observed')}
    return {
        'format': 2,
        'head': 'c' * 40,
        'observed': 'yes',
        'started_at': '2026-12-09T03:00:00+00:00',
        'modules': [_format_2_module('alpha'), _format_2_module('beta')],
        'observation': {
            'shim': {'not_built': 'no C compiler'},
            'not_run': [{'module': 'gamma', 'reason': 'budget'}, {'module': 'delta', 'reason': 'stopped'}],
            'left_observations': ['alpha', 'beta'],
            **flags,
            'second': {'modules': [_format_2_module('alpha')], 'not_run': [], 'left_observations': ['alpha']},
        },
    }


def _format_2_unobserved() -> dict:
    return {
        'format': 2,
        'head': 'd' * 40,
        'observed': 'no',
        'started_at': '2026-12-09T03:00:00+00:00',
        'modules': [_format_2_module('alpha')],
        'observation': None,
    }


def _stored_payload(store: ObservationStore, payload: dict) -> Path:
    run_dir = store.new_run_directory(_STARTED)
    path = run_dir / 'pass.json'
    path.write_text(json.dumps(payload))
    return path


class TestOlderFormats:
    def test_a_format_2_observed_record_lifts_its_not_run_to_the_record(self, store: ObservationStore) -> None:
        _stored_payload(store, _format_2_observed())
        [record] = store.records()
        assert record.not_run == (ModuleNotRun('gamma', NotRunReason.BUDGET), ModuleNotRun('delta', NotRunReason.STOPPED))
        assert record.writer is Writer.OBSERVE_RUN
        assert record.observation is not None
        assert record.observation.second is not None
        second_modules = record.observation.second.modules
        assert [module.wall_seconds for module in (*record.modules, *second_modules)] == [None, None, None]

    def test_a_format_2_unobserved_record_was_written_by_the_audit(self, store: ObservationStore) -> None:
        _stored_payload(store, _format_2_unobserved())
        [record] = store.records()
        assert record.writer is Writer.AUDIT
        assert record.not_run == ()

    def test_a_format_2_observation_without_not_run_is_malformed_and_names_the_field_and_file(
        self, store: ObservationStore,
    ) -> None:
        payload = _format_2_observed()
        del payload['observation']['not_run']
        path = _stored_payload(store, payload)
        with pytest.raises(MalformedPassRecord) as caught:
            store.records()
        assert 'not_run' in str(caught.value)
        assert str(path) in str(caught.value)

    def test_a_format_3_record_with_an_unknown_writer_is_malformed_and_names_writer(self, store: ObservationStore) -> None:
        path = _record_file(_written(store, _plain()))
        payload = json.loads(path.read_text())
        payload['writer'] = 'someone'
        path.write_text(json.dumps(payload))
        with pytest.raises(MalformedPassRecord) as caught:
            store.records()
        assert 'writer' in str(caught.value)
        assert str(path) in str(caught.value)


class TestObservedIffObservation:
    def test_an_observed_record_without_an_observation_is_refused(self) -> None:
        with pytest.raises(ValueError, match='observation') as caught:
            PassRecord('c' * 40, Observed.YES, _STARTED, (_ALPHA,))
        assert "'yes'" in str(caught.value)
        assert 'None' in str(caught.value)

    def test_an_unobserved_record_with_an_observation_is_refused(self) -> None:
        with pytest.raises(ValueError, match='observation') as caught:
            PassRecord('c' * 40, Observed.NO, _STARTED, (_ALPHA,), _observation())
        assert "'no'" in str(caught.value)
        assert 'present' in str(caught.value)

    def test_a_file_breaking_it_is_malformed_and_names_the_file(self, store: ObservationStore) -> None:
        path = _record_file(_written(store, _observed()))
        payload = json.loads(path.read_text())
        payload['observed'] = 'no'
        path.write_text(json.dumps(payload))
        with pytest.raises(MalformedPassRecord) as caught:
            store.records()
        assert str(path) in str(caught.value)
        assert 'observation' in str(caught.value)


def _drop_observation(payload: dict) -> None:
    del payload['observation']


def _flag_module_as_int(payload: dict) -> None:
    payload['observation']['failed_only_observed'][0]['module'] = 1


def _unknown_shim(payload: dict) -> None:
    payload['observation']['shim'] = {'maybe': 'x'}


def _unknown_not_run_reason(payload: dict) -> None:
    payload['not_run'] = [{'module': 'gamma', 'reason': 'bored'}]


def _second_without_left(payload: dict) -> None:
    payload['observation']['second'] = {'modules': [], 'not_run': []}


class TestStrictObservedDecoding:
    @pytest.mark.parametrize(
        ('corrupt', 'field_name'),
        [
            (_drop_observation, 'observation'),
            (_flag_module_as_int, 'failed_only_observed[0].module'),
            (_unknown_shim, 'shim'),
            (_unknown_not_run_reason, 'reason'),
            (_second_without_left, 'left_observations'),
        ],
    )
    def test_a_malformed_observed_record_names_its_field_and_its_file(
        self, store: ObservationStore, corrupt: Callable[[dict], None], field_name: str,
    ) -> None:
        path = _record_file(_written(store, _observed()))
        payload = json.loads(path.read_text())
        corrupt(payload)
        path.write_text(json.dumps(payload))
        with pytest.raises(MalformedPassRecord) as caught:
            store.records()
        assert field_name in str(caught.value)
        assert str(path) in str(caught.value)


class TestUsability:
    def test_two_of_three_modules_completed_with_observations_is_usable(self) -> None:
        assert usability(_observed()) == Usable(usable=2, modules=3)

    def test_exactly_half_is_unusable_and_names_the_module_that_did_not_complete(self) -> None:
        verdict = usability(_observed((_ALPHA, _SCRIPTS), left_observations=frozenset({'alpha'})))
        assert isinstance(verdict, Unusable)
        [reason] = verdict.missing
        assert 'tests/scripts' in reason
        assert 'timeout' in reason

    def test_a_completed_module_that_left_no_observations_does_not_count(self) -> None:
        verdict = usability(_observed((_ALPHA, _BETA, _SCRIPTS), left_observations=frozenset({'alpha'})))
        assert isinstance(verdict, Unusable)
        assert len(verdict.missing) == 2
        assert any('beta' in reason and 'no observations' in reason for reason in verdict.missing)

    def test_a_module_not_run_counts_against_the_pass_and_says_why(self) -> None:
        not_run = (ModuleNotRun('gamma', NotRunReason.BUDGET), ModuleNotRun('delta', NotRunReason.STOPPED))
        verdict = usability(_observed((_ALPHA, _BETA), not_run=not_run))
        assert isinstance(verdict, Unusable)
        assert any('gamma' in reason and 'budget' in reason for reason in verdict.missing)
        assert any('delta' in reason and 'stopped' in reason for reason in verdict.missing)

    def test_a_plain_record_with_two_of_three_modules_completed_is_usable(self) -> None:
        assert usability(_plain((_ALPHA, _BETA, _SCRIPTS), not_run=())) == Usable(usable=2, modules=3)

    def test_a_plain_record_with_exactly_half_completed_is_unusable_and_names_the_module_and_its_end(self) -> None:
        verdict = usability(_plain((_ALPHA, _SCRIPTS), not_run=()))
        assert isinstance(verdict, Unusable)
        [reason] = verdict.missing
        assert 'tests/scripts' in reason
        assert 'timeout' in reason

    def test_a_module_a_plain_pass_did_not_run_counts_against_it_and_says_why(self) -> None:
        verdict = usability(_plain((_ALPHA,), not_run=(ModuleNotRun('gamma', NotRunReason.BUDGET),)))
        assert isinstance(verdict, Unusable)
        assert any('gamma' in reason and '(budget)' in reason for reason in verdict.missing)

    def test_a_usable_plain_record_is_not_a_usable_observed_one(self) -> None:
        record = _plain((_ALPHA, _BETA, _SCRIPTS), not_run=())
        assert isinstance(usability(record), Usable)
        assert observed_usability(record) == Unusable(missing=('not an observed pass',))

    @pytest.mark.parametrize(
        'record',
        [_observed(), _observed((_ALPHA, _SCRIPTS), left_observations=frozenset({'alpha'}))],
        ids=['usable', 'unusable'],
    )
    def test_an_observed_record_s_observed_usability_is_its_usability(self, record: PassRecord) -> None:
        assert observed_usability(record) == usability(record)

    def test_a_pass_that_knew_no_audit_module_is_unusable_and_says_so(self) -> None:
        verdict = usability(_observed((), left_observations=frozenset()))
        assert verdict == Unusable(missing=('the pass knew no audit module',))


class TestObservationDirectory:
    def test_each_run_and_module_has_its_own_directory_inside_the_run_directory(self, tmp_path: Path) -> None:
        run_dir = tmp_path / 'observed-run'
        names = ('alpha', 'tests', 'scripts', 'tests/scripts')
        dirs = [observation_dir(run_dir, run, module) for run in PassRun for module in names]
        assert len(set(dirs)) == len(dirs)
        for path in dirs:
            assert path.is_relative_to(run_dir)
            assert path != run_dir

    def test_a_module_with_a_slash_is_one_directory_deep(self, tmp_path: Path) -> None:
        path = observation_dir(tmp_path, PassRun.FIRST, 'tests/scripts')
        assert path.parent == observation_dir(tmp_path, PassRun.FIRST, 'alpha').parent


def _marker_of(run_dir: Path) -> Path:
    [marker] = run_dir.iterdir()
    return marker


class TestStartedPasses:
    def test_either_kind_starts_a_new_prefixed_directory_whose_start_and_kind_read_back(self, store: ObservationStore) -> None:
        later = store.start_pass(_STARTED + timedelta(hours=2), Observed.NO)
        earlier = store.start_pass(_STARTED, Observed.YES)
        assert later != earlier
        for path in (earlier, later):
            assert path.parent == store.root
            assert path.name.startswith(OBSERVE_RUN_PASS_PREFIX)
        assert store.pass_starts() == (
            PassStart(earlier, _STARTED, Observed.YES),
            PassStart(later, _STARTED + timedelta(hours=2), Observed.NO),
        )

    def test_a_format_1_marker_reads_as_an_observed_start(self, store: ObservationStore) -> None:
        run_dir = store.start_pass(_STARTED, Observed.NO)
        _marker_of(run_dir).write_text(json.dumps({'format': 1, 'started_at': '2026-12-09T03:00:00+00:00'}))
        assert store.pass_starts() == (PassStart(run_dir, _STARTED, Observed.YES),)

    def test_other_run_directories_and_an_unmarked_one_are_ignored(self, store: ObservationStore) -> None:
        store.new_run_directory(_STARTED)
        (store.root / f'{OBSERVE_RUN_PASS_PREFIX}unmarked').mkdir()
        assert store.pass_starts() == ()

    def test_an_absent_store_has_started_no_pass(self, store: ObservationStore) -> None:
        assert store.pass_starts() == ()

    @pytest.mark.parametrize(
        ('marker', 'field_name'),
        [
            ({'format': 1, 'started_at': '2026-12-09T03:00:00'}, 'started_at'),
            ({'format': 2, 'started_at': '2026-12-09T03:00:00', 'observed': 'no'}, 'started_at'),
            ({'format': 2, 'started_at': '2026-12-09T03:00:00+00:00', 'observed': 'maybe'}, 'observed'),
        ],
        ids=['format-1-naive', 'naive', 'unknown-kind'],
    )
    def test_a_malformed_marker_names_its_file_and_its_field(
        self, store: ObservationStore, marker: dict, field_name: str,
    ) -> None:
        path = _marker_of(store.start_pass(_STARTED, Observed.YES))
        path.write_text(json.dumps(marker))
        with pytest.raises(MalformedPassRecord) as caught:
            store.pass_starts()
        assert str(path) in str(caught.value)
        assert field_name in str(caught.value)


class TestStoredPasses:
    def test_each_directory_holding_a_record_is_one_stored_pass_oldest_first(self, store: ObservationStore) -> None:
        observed = _observed()
        later_record = PassRecord('e' * 40, Observed.YES, _STARTED + timedelta(hours=3), observed.modules, observed.observation)
        earlier_record = PassRecord('f' * 40, Observed.YES, _STARTED, observed.modules, observed.observation)
        later_dir = store.start_pass(later_record.started_at, Observed.YES)
        store.write_record(later_dir, later_record)
        earlier_dir = store.start_pass(earlier_record.started_at, Observed.YES)
        store.write_record(earlier_dir, earlier_record)
        store.new_run_directory(_STARTED + timedelta(hours=1))

        assert store.passes() == (StoredPass(earlier_dir, earlier_record), StoredPass(later_dir, later_record))

    def test_records_are_the_records_of_the_stored_passes(self, store: ObservationStore) -> None:
        _written(store, _record(_STARTED + timedelta(hours=1), head='b' * 40))
        _written(store, _record())
        assert store.records() == tuple(stored.record for stored in store.passes())

    def test_an_absent_store_holds_no_stored_pass(self, store: ObservationStore) -> None:
        assert store.passes() == ()

    def test_a_malformed_record_names_its_file(self, store: ObservationStore) -> None:
        path = _record_file(_written(store, _record()))
        path.write_text('{"format": 2}')
        with pytest.raises(MalformedPassRecord) as caught:
            store.passes()
        assert str(path) in str(caught.value)


def _seeded_plain(store: ObservationStore, record: PassRecord) -> None:
    store.write_record(store.start_pass(record.started_at, Observed.NO), record)


_USABLE_PLAIN_MODULES = (_timed(_ALPHA, 30.0), _timed(_BETA, 45.0), _timed(_SCRIPTS, 90.0))


class TestNearestPlainPass:
    def test_the_nearest_usable_plain_pass_of_observe_run_is_the_baseline(self, store: ObservationStore) -> None:
        _seeded_plain(store, _plain(_USABLE_PLAIN_MODULES, started_at=_STARTED - timedelta(hours=30), not_run=()))
        nearest = _plain(_USABLE_PLAIN_MODULES, started_at=_STARTED + timedelta(hours=10), not_run=())
        _seeded_plain(store, nearest)
        _seeded_plain(store, _plain((_ALPHA, _SCRIPTS), started_at=_STARTED, not_run=()))
        audit = PassRecord('a' * 40, Observed.NO, _STARTED - timedelta(hours=1), (_ALPHA, _BETA), writer=Writer.AUDIT)
        store.write_record(store.new_run_directory(audit.started_at), audit)
        observed = _observed()
        later_observed = PassRecord(
            'c' * 40, Observed.YES, _STARTED + timedelta(hours=1), observed.modules, observed.observation,
        )
        store.write_record(store.start_pass(later_observed.started_at, Observed.YES), later_observed)

        assert store.nearest_plain_pass(_STARTED) == PlainPass(nearest.head, nearest.started_at, _USABLE_PLAIN_MODULES)

    def test_of_two_equidistant_usable_plain_passes_the_earlier_is_nearest(self, store: ObservationStore) -> None:
        earlier = _plain(_USABLE_PLAIN_MODULES, started_at=_STARTED - timedelta(hours=5), not_run=())
        _seeded_plain(store, _plain(_USABLE_PLAIN_MODULES, started_at=_STARTED + timedelta(hours=5), not_run=()))
        _seeded_plain(store, earlier)
        nearest = store.nearest_plain_pass(_STARTED)
        assert nearest is not None
        assert nearest.started_at == earlier.started_at

    def test_a_store_of_only_audit_and_observed_records_has_no_plain_pass(self, store: ObservationStore) -> None:
        _written(store, PassRecord('a' * 40, Observed.NO, _STARTED, (_ALPHA, _BETA), writer=Writer.AUDIT))
        _written(store, _observed())
        assert store.nearest_plain_pass(_STARTED) is None

    def test_an_empty_store_has_no_plain_pass(self, store: ObservationStore) -> None:
        store.root.mkdir()
        assert store.nearest_plain_pass(_STARTED) is None

    def test_an_absent_store_has_no_plain_pass(self, store: ObservationStore) -> None:
        assert store.nearest_plain_pass(_STARTED) is None
