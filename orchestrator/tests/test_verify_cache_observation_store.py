"""The verify cache's observation store: the pass record, where a run's logs go, and why no store failure reaches the audit."""

from __future__ import annotations

import json
import os
import subprocess
import sys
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
    StoreMissing,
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
    pass_dir = store.new_pass_directory(record.started_at)
    store.write_record(pass_dir, record)
    return pass_dir


def _record_file(pass_dir: Path) -> Path:
    [path] = pass_dir.glob('*.json')
    return path


class TestPassDirectories:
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

    def test_a_pass_directory_holding_no_record_is_skipped(self, store: ObservationStore) -> None:
        record = _record()
        _written(store, record)
        store.new_pass_directory(_STARTED + timedelta(minutes=5))
        assert store.records() == (record,)

    def test_an_absent_store_holds_no_record(self, store: ObservationStore) -> None:
        assert store.records() == ()

    def test_two_passes_started_at_the_same_instant_get_their_own_directories(self, store: ObservationStore) -> None:
        first = store.new_pass_directory(_STARTED)
        second = store.new_pass_directory(_STARTED)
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
