"""The subset replay (task 12428): its record and public reader, its plain-pass baseline, and the command.

plans/rotating-merge-test-schedule-prd.md section 6.4 and scenario 17.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path

import _pytest_ignore_fixtures as fixtures
import pytest
import pytest_asyncio
from _merge_test_schedule_replay_scene import (
    EVERY_TEST_FILE,
    GREEN_LEFT_OUT,
    MERGE_VERIFY_MS,
    MOVED_AT,
    PLAIN_AT,
    RUN_KEY,
    SUBSET_ONLY,
    ReplayScene,
    build_scene,
)
from _pytest_ignore_fixtures import T0, StepClock
from shared.lane_probe import NO_VERDICT_EXIT_STATUS, NO_VERDICT_READ, NO_VERDICT_VARIABLE
from shared.project_layout import runs_db

from orchestrator.merge_test_schedule import replay
from orchestrator.merge_test_schedule.model import Mode
from orchestrator.merge_test_schedule.plan import enumeration_digest
from orchestrator.merge_test_schedule.replay import (
    REPLAY_COMMAND,
    Baseline,
    MalformedReplayRecord,
    ModuleTiming,
    NoBaseline,
    ReplayRecord,
    baseline_for,
    replay_logs_dir,
    replay_records,
    replays_dir,
    run_replay,
    write_replay_record,
)
from orchestrator.merge_test_schedule.state import (
    last_green_main_commit,
    read_newest_moves,
    read_store_status,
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

    @pytest.mark.parametrize('changes', [
        {'no_baseline': 'and a reason too'},
        {'baseline': None},
    ], ids=['both', 'neither'])
    def test_exactly_one_of_baseline_and_no_baseline_is_set(self, changes):
        with pytest.raises(ValueError, match='exactly one of baseline and no_baseline'):
            _record(**changes)

    def test_a_record_file_with_both_baseline_and_no_baseline_is_malformed(self, tmp_path):
        main = tmp_path / 'main'
        path = write_replay_record(main, _record())
        payload = json.loads(path.read_text())
        payload['no_baseline'] = 'and a reason too'
        path.write_text(json.dumps(payload))

        with pytest.raises(MalformedReplayRecord, match='exactly one of baseline and no_baseline'):
            replay_records(main)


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


# Scenario 17 (PRD section 7) and task item (e): the replay command over the scene of
# _merge_test_schedule_replay_scene.py. A test that runs the replayed legs spawns nested pytest
# sessions, so it is large; one that stops at a gate or at the row's decode is medium.

DID_NOT_RUN = f'# {REPLAY_COMMAND}: did not run'
COULD_NOT_RUN = f'# {REPLAY_COMMAND}: could not run'


@pytest_asyncio.fixture
async def scene(tmp_path, monkeypatch) -> ReplayScene:
    return await build_scene(tmp_path, monkeypatch)


async def _replay(
    scene: ReplayScene, capsys, nodes=(), *, clock=None, lane_reads_no_verdict: bool = False, **schedule,
) -> tuple[int, list[str]]:
    config = scene.config(**schedule)
    capsys.readouterr()
    rc = await run_replay(config, nodes, clock=clock or StepClock(), lane_reads_no_verdict=lane_reads_no_verdict)
    return rc, capsys.readouterr().out.splitlines()


def _did_not_run(lines: list[str]) -> list[str]:
    return [line for line in lines if line.startswith(DID_NOT_RUN)]


def _write_records_today(scene: ReplayScene, count: int, *, tip: str = 'c' * 40) -> None:
    """*count* replay records started earlier today, the newest naming *tip*."""
    for n in range(count):
        write_replay_record(
            scene.main,
            _record(started_at=T0 - timedelta(hours=n + 1), run_key=f'earlier-{n:010d}', tip_commit=tip),
        )


@pytest.mark.asyncio
class TestScenario17:
    @pytest.mark.large
    @pytest.mark.parametrize('lane_reads_no_verdict', [False, True])
    async def test_scenario_17_replays_the_row_on_its_commit_with_the_files_really_out(
        self, scene, capsys, lane_reads_no_verdict,
    ):
        """A red replay exits 1 whether or not the lane reads the no-verdict status (task 15015)."""
        clock = StepClock(timedelta(seconds=3))

        rc, lines = await _replay(scene, capsys, clock=clock, lane_reads_no_verdict=lane_reads_no_verdict)

        assert rc == 1
        assert any(line.startswith(f'FAILED {SUBSET_ONLY}') for line in lines), lines
        assert not scene.recorded() & {'alpha/tests/test_b.py::test_b', 'beta/tests/test_d.py::test_d'}
        assert {'alpha/tests/test_a.py::test_a', 'beta/tests/test_e.py::test_e'} <= scene.recorded()
        (record,) = replay_records(scene.main)
        assert (record.run_key, record.tip_commit, record.moved_at) == (RUN_KEY, scene.tip, MOVED_AT)
        assert (record.left_out, record.applied, record.trimmed) == (2, 2, 0)
        assert [(m.module, m.excluded, m.wall_seconds, m.collected_nothing) for m in record.modules] == [
            ('alpha', ('alpha/tests/test_b.py',), 3.0, False),
            ('beta', ('beta/tests/test_d.py',), 3.0, False),
        ]
        assert record.wall_seconds == 6.0
        assert record.cpu_seconds == pytest.approx(sum(m.cpu_seconds for m in record.modules))
        assert record.baseline == Baseline(
            head=scene.tip, started_at=PLAIN_AT, wall_seconds=10.0, cpu_seconds=6.5,
            apart_seconds=abs((record.started_at - PLAIN_AT).total_seconds()),
        )
        assert record.no_baseline is None
        assert record.merge_verify_wall_seconds == MERGE_VERIFY_MS / 1000
        assert record.failing == (SUBSET_ONLY,)
        assert record.failing_overflow == 0

    @pytest.mark.large
    @pytest.mark.parametrize('lane_reads_no_verdict', [False, True])
    async def test_scenario_17_green_subset_exits_0_with_the_summary_line(
        self, tmp_path, monkeypatch, capsys, lane_reads_no_verdict,
    ):
        """A green replay that ran tests exits 0 whether or not the lane reads the no-verdict status (task 15015)."""
        scene = await build_scene(tmp_path, monkeypatch, left_out=GREEN_LEFT_OUT)

        rc, lines = await _replay(scene, capsys, lane_reads_no_verdict=lane_reads_no_verdict)

        assert rc == 0, lines
        assert any(line.startswith('== 0 failed, 0 errors in ') for line in lines), lines
        assert not [line for line in lines if line.startswith('FAILED')]
        (record,) = replay_records(scene.main)
        assert record.failing == ()

    @pytest.mark.large
    async def test_scenario_17_writes_no_coverage_and_moves_no_cursor(self, scene, capsys):
        schedule = scene.config().merge_test_schedule
        before = (
            read_store_status(scene.store),
            {path: last_green_main_commit(scene.store, scene.git, path, config=schedule) for path in scene.enumeration},
            await read_newest_moves(scene.store, 50),
        )

        await _replay(scene, capsys)

        after = (
            read_store_status(scene.store),
            {path: last_green_main_commit(scene.store, scene.git, path, config=schedule) for path in scene.enumeration},
            await read_newest_moves(scene.store, 50),
        )
        assert after == before
        assert len(replay_records(scene.main)) == 1

    @pytest.mark.large
    async def test_scenario_17_no_plain_pass_yet_is_a_record_without_a_baseline(self, tmp_path, monkeypatch, capsys):
        scene = await build_scene(tmp_path, monkeypatch, plain_pass=False)

        await _replay(scene, capsys)

        (record,) = replay_records(scene.main)
        assert record.baseline is None
        assert record.no_baseline is not None
        assert 'plain pass' in record.no_baseline

    async def test_scenario_17_mode_off_does_not_run(self, scene, capsys):
        rc, lines = await _replay(scene, capsys, mode='off')

        assert rc == 0
        (line,) = _did_not_run(lines)
        assert 'off' in line
        assert replay_records(scene.main) == ()
        assert scene.recorded() == set()

    async def test_scenario_17_a_reached_daily_cap_does_not_run(self, scene, capsys):
        _write_records_today(scene, 2)

        rc, lines = await _replay(scene, capsys)

        assert rc == 0
        (line,) = _did_not_run(lines)
        assert 'replay_runs_per_day' in line
        assert len(replay_records(scene.main)) == 2
        assert scene.recorded() == set()

    async def test_scenario_17_a_cap_of_0_never_runs(self, scene, capsys):
        rc, lines = await _replay(scene, capsys, replay_runs_per_day=0)

        assert rc == 0
        (line,) = _did_not_run(lines)
        assert 'replay_runs_per_day' in line
        assert replay_records(scene.main) == ()

    @pytest.mark.large
    async def test_scenario_17_records_of_another_day_do_not_count_against_the_cap(self, scene, capsys):
        for n in range(2):
            write_replay_record(
                scene.main, _record(started_at=T0 - timedelta(days=1, hours=n), run_key=f'yesterday-{n:08d}'),
            )

        await _replay(scene, capsys)

        assert len(replay_records(scene.main)) == 3

    @pytest.mark.large
    async def test_scenario_17_row_choice_passes_over_rows_that_are_not_their_commits_verdict(self, scene, capsys):
        direct = scene.advance_main('direct commit')
        rebased = scene.advance_main('landing the verdict did not test')
        await scene.move(rebased, 'rebased-run-key', moved_from=direct, now=MOVED_AT + timedelta(minutes=1))
        scene.verdict(scene.advance_main('the tree the verdict tested'), 'rebased-run-key')
        mode_off = scene.advance_main('a landing in mode off')
        await scene.move(mode_off, 'mode-off-run-key', mode=Mode.OFF, now=MOVED_AT + timedelta(minutes=2))
        scene.verdict(mode_off, 'mode-off-run-key')
        moves = await read_newest_moves(scene.store, 50)
        assert isinstance(moves, tuple)
        assert [move.tip_commit for move in moves] == [mode_off, rebased, direct, scene.tip]
        assert moves[2].run_key is None

        await _replay(scene, capsys)

        (record,) = replay_records(scene.main)
        assert (record.tip_commit, record.run_key) == (scene.tip, RUN_KEY)

    async def test_scenario_17_no_qualifying_row_does_not_run(self, tmp_path, monkeypatch, capsys):
        scene = await build_scene(tmp_path, monkeypatch, verdict_passed=False)

        rc, lines = await _replay(scene, capsys)

        assert rc == 0
        (line,) = _did_not_run(lines)
        assert 'row' in line
        assert replay_records(scene.main) == ()

    async def test_scenario_17_a_digest_mismatch_skips_the_row_naming_both_digests(self, tmp_path, monkeypatch, capsys):
        scene = await build_scene(tmp_path, monkeypatch, digest='0' * 64)

        rc, lines = await _replay(scene, capsys)

        assert rc == 0
        actual = enumeration_digest(scene.enumeration)
        assert [line for line in lines if '0' * 64 in line and actual in line], lines
        assert replay_records(scene.main) == ()
        assert scene.recorded() == set()

    @pytest.mark.large
    async def test_scenario_17_reads_and_writes_only_under_the_main_checkout(self, scene, capsys):
        await _replay(scene, capsys)

        (record,) = replay_records(scene.main)
        assert record.baseline is not None
        assert record.merge_verify_wall_seconds == MERGE_VERIFY_MS / 1000
        assert (replays_dir(scene.main) / 'logs').is_dir()
        assert not (scene.worktree / 'data').exists()

    @pytest.mark.large
    async def test_scenario_17_confirm_by_ids_runs_only_those_tests_and_writes_no_record(self, scene, capsys):
        _write_records_today(scene, 2, tip=scene.tip)

        rc, lines = await _replay(scene, capsys, nodes=(SUBSET_ONLY,))

        assert rc != 0
        assert any(line.startswith(f'FAILED {SUBSET_ONLY}') for line in lines), lines
        assert scene.recorded() == {'alpha/tests/test_a.py::test_a'}
        assert len(replay_records(scene.main)) == 2


# Task 15015: under the lane's handshake a replay that did not run, or ran no test, gives the lane no
# verdict (exit NO_VERDICT_EXIT_STATUS), so a capped or gated recheck never clears a held red.


async def _cap_reached(tmp_path, monkeypatch) -> tuple[ReplayScene, dict[str, object]]:
    scene = await build_scene(tmp_path, monkeypatch)
    _write_records_today(scene, 2)
    return scene, {}


async def _mode_off(tmp_path, monkeypatch) -> tuple[ReplayScene, dict[str, object]]:
    return await build_scene(tmp_path, monkeypatch), {'mode': 'off'}


async def _cap_of_0(tmp_path, monkeypatch) -> tuple[ReplayScene, dict[str, object]]:
    return await build_scene(tmp_path, monkeypatch), {'replay_runs_per_day': 0}


async def _no_qualifying_row(tmp_path, monkeypatch) -> tuple[ReplayScene, dict[str, object]]:
    return await build_scene(tmp_path, monkeypatch, verdict_passed=False), {}


async def _digest_mismatch(tmp_path, monkeypatch) -> tuple[ReplayScene, dict[str, object]]:
    return await build_scene(tmp_path, monkeypatch, digest='0' * 64), {}


@pytest.mark.asyncio
class TestScenario17NoVerdict:
    @pytest.mark.parametrize('stage', [_mode_off, _cap_reached, _cap_of_0, _no_qualifying_row, _digest_mismatch])
    async def test_scenario_17_a_replay_that_did_not_run_gives_the_lane_no_verdict(
        self, tmp_path, monkeypatch, capsys, stage,
    ):
        scene, schedule = await stage(tmp_path, monkeypatch)
        records_before = replay_records(scene.main)

        rc, lines = await _replay(scene, capsys, lane_reads_no_verdict=True, **schedule)

        assert rc == NO_VERDICT_EXIT_STATUS
        assert len(_did_not_run(lines)) == 1, lines
        assert replay_records(scene.main) == records_before
        assert scene.recorded() == set()

    @pytest.mark.parametrize(('lane_reads_no_verdict', 'exit_status'), [(True, NO_VERDICT_EXIT_STATUS), (False, 0)])
    async def test_scenario_17_a_config_with_no_full_breadth_plan_gives_the_lane_no_verdict(
        self, scene, capsys, lane_reads_no_verdict, exit_status,
    ):
        config = scene.config().model_copy(update={'merge_verify_breadth': 'scoped'})
        capsys.readouterr()

        rc = await run_replay(config, (), clock=StepClock(), lane_reads_no_verdict=lane_reads_no_verdict)

        assert rc == exit_status
        (line,) = _did_not_run(capsys.readouterr().out.splitlines())
        assert 'merge_verify_breadth' in line
        assert replay_records(scene.main) == ()
        assert scene.recorded() == set()

    async def test_scenario_17_a_replay_that_could_not_run_still_exits_1_under_the_handshake(self, scene, capsys):
        replays_dir(scene.main).mkdir(parents=True)
        (replays_dir(scene.main) / '20261222T090000Z-broken.json').write_text('{"format": 1}\n')

        rc, lines = await _replay(scene, capsys, lane_reads_no_verdict=True)

        assert rc == 1
        assert [line for line in lines if line.startswith(COULD_NOT_RUN)], lines

    async def test_scenario_17_a_confirm_that_did_not_run_exits_0_under_the_handshake(self, scene, capsys):
        rc, lines = await _replay(scene, capsys, nodes=(SUBSET_ONLY,), lane_reads_no_verdict=True, mode='off')

        assert rc == 0
        assert len(_did_not_run(lines)) == 1, lines

    @pytest.mark.large
    @pytest.mark.parametrize(('lane_reads_no_verdict', 'exit_status'), [(True, NO_VERDICT_EXIT_STATUS), (False, 0)])
    async def test_scenario_17_a_replay_that_ran_no_test_gives_the_lane_no_verdict(
        self, tmp_path, monkeypatch, capsys, lane_reads_no_verdict, exit_status,
    ):
        scene = await build_scene(tmp_path, monkeypatch, left_out=EVERY_TEST_FILE)

        rc, _lines = await _replay(scene, capsys, lane_reads_no_verdict=lane_reads_no_verdict)

        assert rc == exit_status
        (record,) = replay_records(scene.main)
        assert record.modules and all(module.collected_nothing for module in record.modules)
        assert scene.recorded() == set()


_PASSES_ALONE = fixtures.RECORDING_PRELUDE + '''

def test_a():
    _record('alpha/tests/test_a.py::test_a')
'''

_FAILS = fixtures.RECORDING_PRELUDE + '''

def test_c():
    _record('alpha/tests/test_c.py::test_c')
    assert False, 'test_c fails at the newer commit'
'''


@pytest.mark.asyncio
class TestReplayedCommit:
    """The replay and its confirm run on the replayed row's commit, never on main's head."""

    @pytest.mark.large
    async def test_the_replay_runs_the_rows_commit_not_a_newer_head(self, scene, capsys):
        newer = scene.commit_on_main('test_c fails from here', {'alpha/tests/test_c.py': _FAILS})
        await scene.move(newer, 'no-selection-run-key', left_out=None, now=MOVED_AT + timedelta(minutes=1))
        scene.verdict(newer, 'no-selection-run-key')
        moves = await read_newest_moves(scene.store, 50)
        assert isinstance(moves, tuple)
        assert (moves[0].tip_commit, moves[0].run_key, moves[0].excluded_bits) == (newer, 'no-selection-run-key', None)

        rc, lines = await _replay(scene, capsys)

        assert rc != 0
        (record,) = replay_records(scene.main)
        assert record.tip_commit == scene.tip
        assert record.failing == (SUBSET_ONLY,)
        assert 'alpha/tests/test_c.py::test_c' in scene.recorded()
        assert not [line for line in lines if 'test_c' in line and line.startswith('FAILED')]

    @pytest.mark.large
    async def test_a_confirm_runs_on_the_newest_records_commit_after_a_newer_landing(self, scene, capsys):
        _write_records_today(scene, 1, tip=scene.tip)
        newer = scene.commit_on_main('test_a passes alone from here', {'alpha/tests/test_a.py': _PASSES_ALONE})
        await scene.move(newer, 'newer-run-key', now=MOVED_AT + timedelta(minutes=1))
        scene.verdict(newer, 'newer-run-key')

        rc, lines = await _replay(scene, capsys, nodes=(SUBSET_ONLY,))

        assert rc != 0
        assert any(line.startswith(f'FAILED {SUBSET_ONLY}') for line in lines), lines

    async def test_a_confirm_with_no_replay_record_could_not_run(self, scene, capsys):
        rc, lines = await _replay(scene, capsys, nodes=(SUBSET_ONLY,))

        assert rc == 1
        assert [line for line in lines if line.startswith(COULD_NOT_RUN) and 'no replay record' in line], lines
        assert scene.recorded() == set()

    async def test_a_commit_no_worktree_can_be_made_at_could_not_run(self, scene, capsys):
        _write_records_today(scene, 1, tip='0' * 40)

        rc, lines = await _replay(scene, capsys, nodes=(SUBSET_ONLY,))

        assert rc == 1
        assert [line for line in lines if line.startswith(COULD_NOT_RUN) and '0' * 40 in line], lines
        assert scene.recorded() == set()


#: The env override of verify_cold_preprovision_command, which conftest.py pins empty for every test.
PROVISION_ENV = 'ORCH_VERIFY_COLD_PREPROVISION_COMMAND'


@pytest.mark.asyncio
class TestReplayFailurePaths:
    async def test_a_failed_provision_exits_1_with_no_record(self, scene, capsys, monkeypatch):
        monkeypatch.setenv(PROVISION_ENV, 'exit 3')

        rc, lines = await _replay(scene, capsys)

        assert rc == 1
        assert [line for line in lines if 'verify_cold_preprovision_command failed' in line], lines
        assert not [line for line in lines if line.startswith('FAILED')]
        assert replay_records(scene.main) == ()
        assert scene.recorded() == set()

    async def test_a_malformed_replay_record_could_not_run(self, scene, capsys):
        replays_dir(scene.main).mkdir(parents=True)
        (replays_dir(scene.main) / '20261222T090000Z-broken.json').write_text('{"format": 1}\n')

        rc, lines = await _replay(scene, capsys)

        assert rc == 1
        assert [line for line in lines if line.startswith(COULD_NOT_RUN) and 'broken.json' in line], lines
        assert scene.recorded() == set()

    async def test_a_merge_verify_row_that_does_not_parse_could_not_run(self, scene, capsys):
        with sqlite3.connect(runs_db(scene.main)) as conn:
            conn.execute("UPDATE events SET data = '{not json'")

        rc, lines = await _replay(scene, capsys)

        assert rc == 1
        assert [line for line in lines if line.startswith(COULD_NOT_RUN) and 'runs.db' in line], lines
        assert replay_records(scene.main) == ()

    async def test_old_log_directories_are_pruned_when_a_replay_starts(self, scene, capsys, monkeypatch):
        logs = replay_logs_dir(scene.main)
        old, recent = logs / '20261101T000000Z-old', logs / '20261221T000000Z-recent'
        for directory, at in ((old, T0 - timedelta(days=31)), (recent, T0 - timedelta(days=1))):
            directory.mkdir(parents=True)
            os.utime(directory, (at.timestamp(), at.timestamp()))
        monkeypatch.setenv(PROVISION_ENV, 'exit 3')

        await _replay(scene, capsys)

        assert not old.exists()
        assert recent.is_dir()
        assert len([path for path in logs.iterdir() if path.is_dir()]) == 2

    @pytest.mark.large
    async def test_failing_ids_past_the_cap_are_counted_not_kept(self, scene, capsys, monkeypatch):
        monkeypatch.setattr(replay, 'FAILING_CAP', 0)

        await _replay(scene, capsys)

        (record,) = replay_records(scene.main)
        assert (record.failing, record.failing_overflow) == ((), 1)


class TestReplayCli:
    def test_scenario_17_the_cli_in_mode_off_prints_the_did_not_run_line(self, tmp_path, monkeypatch):
        from click.testing import CliRunner

        from orchestrator.cli import main

        scene = asyncio.run(build_scene(tmp_path, monkeypatch))
        monkeypatch.delenv('PROJECT_ROOT', raising=False)

        result = CliRunner().invoke(
            main, ['merge-test-schedule', 'replay', '--config', str(scene.write_config(mode='off'))],
        )

        assert result.exit_code == 0, result.output
        assert _did_not_run(result.output.splitlines()), result.output
        assert replay_records(scene.main) == ()

    def test_scenario_17_the_cli_under_the_lane_handshake_gives_no_verdict(self, tmp_path, monkeypatch):
        from click.testing import CliRunner

        from orchestrator.cli import main

        scene = asyncio.run(build_scene(tmp_path, monkeypatch))
        monkeypatch.delenv('PROJECT_ROOT', raising=False)
        monkeypatch.setenv(NO_VERDICT_VARIABLE, NO_VERDICT_READ)

        result = CliRunner().invoke(
            main, ['merge-test-schedule', 'replay', '--config', str(scene.write_config(mode='off'))],
        )

        assert result.exit_code == NO_VERDICT_EXIT_STATUS, result.output
        assert _did_not_run(result.output.splitlines()), result.output
        assert replay_records(scene.main) == ()
