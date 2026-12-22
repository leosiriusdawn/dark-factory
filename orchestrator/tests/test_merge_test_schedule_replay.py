"""The subset replay (task 12428): its record and public reader, its plain-pass baseline, and the command.

plans/rotating-merge-test-schedule-prd.md section 6.4 and scenario 17.
"""

from __future__ import annotations

import dataclasses
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from orchestrator.merge_test_schedule.replay import (
    Baseline,
    MalformedReplayRecord,
    ModuleTiming,
    NoBaseline,
    ReplayRecord,
    baseline_for,
    replay_records,
    replays_dir,
    write_replay_record,
)
from orchestrator.offline_lane_records import EndedBy
from orchestrator.verify_cache.observation_store import (
    CpuTimes,
    ModulePass,
    ObservationStore,
    Observed,
    PassObservation,
    PassRecord,
    ShimBuilt,
    StoreMissing,
    Writer,
)

pytestmark = pytest.mark.medium

T0 = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)


def _record(**changes) -> ReplayRecord:
    record = ReplayRecord(
        run_key='k' * 16,
        tip_commit='c' * 40,
        moved_at=T0 - timedelta(hours=2),
        started_at=T0,
        host='verify-host-1',
        modules=(
            ModuleTiming('alpha', wall_seconds=3.0, cpu_seconds=2.5, completed=True, collected_nothing=False,
                         excluded=('alpha/tests/test_b.py',)),
            ModuleTiming('gamma', wall_seconds=0.5, cpu_seconds=0.25, completed=False, collected_nothing=True,
                         excluded=('gamma/tests/test_g.py',)),
        ),
        left_out=2,
        applied=2,
        trimmed=0,
        wall_seconds=3.0,
        cpu_seconds=2.5,
        baseline=Baseline(head='h' * 40, started_at=T0 - timedelta(hours=1), wall_seconds=10.0, cpu_seconds=8.0,
                          apart_seconds=3600.0),
        no_baseline=None,
        merge_verify_wall_seconds=42.5,
        failing=('alpha::tests/test_a.py::test_a',),
        failing_overflow=0,
    )
    return dataclasses.replace(record, **changes)


class TestReplayRecord:
    def test_round_trips_through_json(self):
        record = _record()
        assert ReplayRecord.from_json(json.loads(json.dumps(record.to_json())), 'ReplayRecord') == record

    def test_round_trips_without_a_baseline(self):
        record = _record(baseline=None, no_baseline='no plain pass yet', merge_verify_wall_seconds=None)
        assert ReplayRecord.from_json(json.loads(json.dumps(record.to_json())), 'ReplayRecord') == record

    def test_a_naive_time_is_refused_naming_the_field(self):
        payload = _record().to_json()
        payload['started_at'] = T0.replace(tzinfo=None).isoformat()
        with pytest.raises(ValueError, match='started_at'):
            ReplayRecord.from_json(payload, 'ReplayRecord')

    def test_a_naive_time_is_refused_at_construction(self):
        with pytest.raises(ValueError, match='moved_at'):
            _record(moved_at=T0.replace(tzinfo=None))

    def test_an_unknown_format_is_refused(self):
        payload = _record().to_json()
        payload['format'] = 999
        with pytest.raises(ValueError, match='format'):
            ReplayRecord.from_json(payload, 'ReplayRecord')

    def test_a_missing_key_is_refused_naming_it(self):
        payload = _record().to_json()
        del payload['host']
        with pytest.raises((TypeError, ValueError), match='host'):
            ReplayRecord.from_json(payload, 'ReplayRecord')


class TestReplayRecordStorage:
    def test_records_are_read_back_oldest_first(self, tmp_path):
        main = tmp_path / 'main'
        later = _record(started_at=T0 + timedelta(hours=1), run_key='later-run-key-0')
        earlier = _record(started_at=T0, run_key='earlier-run-key')

        write_replay_record(main, later)
        write_replay_record(main, earlier)

        assert replays_dir(main) == main / 'data' / 'orchestrator' / 'merge-schedule-replays'
        assert replay_records(main) == (earlier, later)

    def test_no_directory_reads_as_no_records(self, tmp_path):
        assert replay_records(tmp_path / 'main') == ()

    def test_a_malformed_record_names_its_file(self, tmp_path):
        main = tmp_path / 'main'
        write_replay_record(main, _record())
        bad = replays_dir(main) / '20261222T130000Z-broken.json'
        bad.write_text('{"format": 1}\n')

        with pytest.raises(MalformedReplayRecord, match='broken.json'):
            replay_records(main)


def _module(name: str, *, wall: float | None, user: float = 1.0, system: float = 0.5, completed: bool = True):
    ended = EndedBy.EXIT if completed else EndedBy.TIMEOUT
    return ModulePass(name, CpuTimes(user, system), ended, completed, wall_seconds=wall)


def _write(store: ObservationStore, started_at: datetime, modules, *, head: str = 'h' * 40, observed=Observed.NO):
    observation = None
    if observed is Observed.YES:
        observation = PassObservation(
            shim=ShimBuilt(Path('/shim')), left_observations=frozenset(module.module for module in modules),
            failed_only_observed=frozenset(), failed_unobserved_too=frozenset(), rerun_without_verdict=frozenset(),
            no_longer_observed=frozenset(), second=None,
        )
    record = PassRecord(head, observed, started_at, tuple(modules), observation, writer=Writer.OBSERVE_RUN)
    store.write_record(store.new_run_directory(started_at), record)


_THREE = ('alpha', 'beta', 'gamma')


class TestBaselineFor:
    def test_the_nearest_plain_pass_summed_over_the_replayed_modules(self, tmp_path):
        store = ObservationStore(tmp_path / 'obs')
        _write(store, T0 - timedelta(hours=10), [_module(m, wall=100.0) for m in _THREE], head='far' * 10)
        near = T0 - timedelta(minutes=30)
        _write(store, near, [
            _module('alpha', wall=4.0, user=3.0, system=1.0),
            _module('beta', wall=6.0, user=2.0, system=0.5),
            _module('gamma', wall=50.0, user=9.0, system=9.0),
        ], head='near' * 10)

        baseline = baseline_for(store, ('alpha', 'beta'), T0)

        assert baseline == Baseline(
            head='near' * 10, started_at=near, wall_seconds=10.0, cpu_seconds=6.5, apart_seconds=1800.0,
        )

    def test_an_observed_pass_is_never_the_baseline(self, tmp_path):
        store = ObservationStore(tmp_path / 'obs')
        _write(store, T0 - timedelta(hours=5), [_module(m, wall=2.0) for m in _THREE], head='plain' * 8)
        _write(store, T0, [_module(m, wall=9.0) for m in _THREE], head='seen' * 10, observed=Observed.YES)

        baseline = baseline_for(store, _THREE, T0)

        assert isinstance(baseline, Baseline)
        assert baseline.head == 'plain' * 8

    def test_no_plain_pass_yet_is_no_baseline(self, tmp_path):
        result = baseline_for(ObservationStore(tmp_path / 'obs'), _THREE, T0)
        assert isinstance(result, NoBaseline)
        assert 'plain pass' in result.reason

    @pytest.mark.parametrize('modules, named', [
        ([_module('alpha', wall=1.0), _module('beta', wall=1.0), _module('gamma', wall=1.0, completed=False)], 'gamma'),
        ([_module('alpha', wall=1.0), _module('beta', wall=1.0)], 'gamma'),
        ([_module('alpha', wall=1.0), _module('beta', wall=1.0), _module('gamma', wall=None)], 'gamma'),
    ], ids=['did-not-complete', 'absent', 'unmeasured'])
    def test_a_replayed_module_the_pass_cannot_time_is_no_baseline(self, tmp_path, modules, named):
        store = ObservationStore(tmp_path / 'obs')
        _write(store, T0, modules)

        result = baseline_for(store, _THREE, T0)

        assert isinstance(result, NoBaseline)
        assert named in result.reason

    def test_a_missing_store_is_no_baseline(self):
        result = baseline_for(StoreMissing('no main checkout for /x'), _THREE, T0)
        assert isinstance(result, NoBaseline)
        assert 'no main checkout' in result.reason

    def test_a_malformed_record_is_no_baseline(self, tmp_path):
        store = ObservationStore(tmp_path / 'obs')
        _write(store, T0, [_module(m, wall=1.0) for m in _THREE])
        broken = store.new_run_directory(T0)
        (broken / 'pass.json').write_text('{"format": 3}\n')

        result = baseline_for(store, _THREE, T0)

        assert isinstance(result, NoBaseline)
        assert str(broken) in result.reason
