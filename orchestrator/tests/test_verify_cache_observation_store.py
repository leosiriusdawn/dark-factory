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
    RECORD_FORMAT,
    RETENTION,
    STORE_DIRNAME,
    CpuTimes,
    MalformedPassRecord,
    ModulePass,
    ObservationStore,
    Observed,
    PassRecord,
    Pruned,
    RunDirectory,
    StoreMissing,
    open_run_directory,
    store_of,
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
