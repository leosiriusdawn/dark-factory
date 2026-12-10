"""A verify run's scope registry stops what the run started (task 7805).

Real processes throughout: the stateful fake ``systemd-run`` / ``systemctl``
from ``_fake_systemd_scopes`` models each scope as its spawn's process group,
so a stopped scope's reparented orphan really dies. Only the public API of
``orchestrator.verify_scope_registry`` is driven.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import subprocess
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path

import pytest
from _fake_systemd_scopes import (
    CHILD_OWN_TIME_BUDGET_SECS,
    FakeScopeSystemd,
    calls,
    fresh_unit,
    hang_up_owner,
    kill_if_alive,
    launch_scope,
    orphan_command,
    read_pidfile,
    read_ready_unit,
    sigkill_owner,
    start_scope_owner,
    wait_pid_gone,
)
from _fake_systemd_scopes import fake_scope_systemd as fake_scope_systemd
from shared.proc_group import pid_running
from shared.testing_fake_clock import FakeClock
from shared.testing_own_time import exited_unreaped, wait_on_own_time
from shared.verify_scope_tag import scope_tag_for, verify_scope_unit_name

from orchestrator.verify_scope_registry import (
    ScopeRun,
    StopCause,
    reap_dead_runs,
    record_scope,
    registry_dir,
    scope_run,
)

pytestmark = pytest.mark.medium

_REGISTRY_LOGGER = 'orchestrator.verify_scope_registry'


def _kill_and_stop(unit: str) -> list[str]:
    return [f'--user kill --signal=SIGKILL {unit}', f'--user stop {unit}']


def _launch_orphaned(unit: str, pidfile: Path) -> int:
    launch_scope(unit, orphan_command(pidfile))
    return read_pidfile(pidfile)


def _start_orphaned_scope(run: ScopeRun, pidfile: Path) -> tuple[str, int]:
    unit = fresh_unit()
    run.record(unit)
    return unit, _launch_orphaned(unit, pidfile)


def _warnings(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]


def _records(directory: Path) -> list[Path]:
    return sorted(directory.glob('*.jsonl'))


@pytest.mark.timeout(60)
class TestScopeRunLifecycle:
    def test_close_stops_a_recorded_scope_and_reports_it(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
        caplog: pytest.LogCaptureFixture,
    ):
        caplog.set_level(logging.WARNING, logger=_REGISTRY_LOGGER)
        directory = registry_dir(tmp_path / 'worktrees')
        run = ScopeRun.open(directory, project='proj-a')
        unit, orphan = _start_orphaned_scope(run, tmp_path / 'orphan.pid')
        try:
            stops = run.close()

            assert wait_pid_gone(orphan), f'orphan {orphan} outlived close()'
            for line in _kill_and_stop(unit):
                assert line in calls(fake_scope_systemd)
            assert _records(directory) == []
            assert [(s.unit, s.project) for s in stops] == [(unit, 'proj-a')]
            assert stops[0].age_secs >= 0
            warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
            assert any(
                unit in m and 'proj-a' in m and f'age {stops[0].age_secs:.1f}s' in m
                for m in warnings
            ), warnings
        finally:
            kill_if_alive(orphan)

    def test_an_open_run_holds_exactly_one_visible_record(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
    ):
        worktree_base = tmp_path / 'worktrees'
        directory = registry_dir(worktree_base)
        assert directory == worktree_base / '.verify_scope_runs'
        run = ScopeRun.open(directory, project='proj-a')
        try:
            entries = list(directory.iterdir())
            assert len(entries) == 1, entries
            assert entries[0].suffix == '.jsonl', entries
        finally:
            run.close()

    def test_a_scope_that_already_exited_is_neither_stopped_nor_logged(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
        caplog: pytest.LogCaptureFixture,
    ):
        caplog.set_level(logging.WARNING, logger=_REGISTRY_LOGGER)
        run = ScopeRun.open(registry_dir(tmp_path), project='proj-a')
        unit = fresh_unit()
        run.record(unit)
        launch_scope(unit, 'true')

        assert run.close() == []
        assert calls(fake_scope_systemd) == [f'--user is-active {unit}']
        assert not [r for r in caplog.records if unit in r.getMessage()]

    @pytest.mark.parametrize('unit', [
        'orchestrator-reify.service',
        'df-verify-x.service',
        'df-verify-x.scope',
        'df-verify-t7805-abcdefabcdef.scope',
        'df-verify-Proj-0000beef-abcdefabcdef.scope',
    ])
    def test_record_refuses_a_name_outside_the_verify_scope_namespace(
        self, unit: str, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
    ):
        run = ScopeRun.open(registry_dir(tmp_path), project='proj-a')
        with pytest.raises(ValueError, match=unit.replace('.', r'\.')):
            run.record(unit)
        run.close()
        assert not [c for c in calls(fake_scope_systemd) if ' kill ' in c or ' stop ' in c]

    def test_record_accepts_the_name_verify_builds(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
    ):
        run = ScopeRun.open(registry_dir(tmp_path), project='proj-a')
        try:
            run.record(verify_scope_unit_name(scope_tag_for(tmp_path), 'abcdefabcdef'))
        finally:
            run.close()

    def test_stop_all_then_close_stops_each_scope_once(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
    ):
        run = ScopeRun.open(registry_dir(tmp_path), project='proj-a')
        first, first_orphan = _start_orphaned_scope(run, tmp_path / 'first.pid')
        second, second_orphan = _start_orphaned_scope(run, tmp_path / 'second.pid')
        try:
            stopped = run.stop_all(StopCause.WATCHDOG)
            assert run.close() == []

            assert sorted(s.unit for s in stopped) == sorted([first, second])
            assert wait_pid_gone(first_orphan) and wait_pid_gone(second_orphan)
            recorded = calls(fake_scope_systemd)
            for unit in (first, second):
                for line in _kill_and_stop(unit):
                    assert recorded.count(line) == 1, recorded
        finally:
            kill_if_alive(first_orphan)
            kill_if_alive(second_orphan)

    def test_a_scope_the_watchdog_saw_before_its_spawn_is_stopped_at_run_end(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
    ):
        directory = registry_dir(tmp_path / 'worktrees')
        run = ScopeRun.open(directory, project='proj-a')
        unit = fresh_unit()
        run.record(unit)
        orphan = None
        try:
            assert run.stop_all(StopCause.WATCHDOG) == []
            orphan = _launch_orphaned(unit, tmp_path / 'orphan.pid')

            stops = run.close()

            assert [s.unit for s in stops] == [unit], 'run end did not re-probe the unit'
            assert wait_pid_gone(orphan), f'orphan {orphan} outlived close()'
            assert _records(directory) == []
        finally:
            kill_if_alive(orphan)

    def test_close_without_systemctl_returns_nothing_and_does_not_raise(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
        monkeypatch: pytest.MonkeyPatch,
    ):
        run = ScopeRun.open(registry_dir(tmp_path), project='proj-a')
        _, orphan = _start_orphaned_scope(run, tmp_path / 'orphan.pid')
        empty = tmp_path / 'empty-bin'
        empty.mkdir()
        try:
            monkeypatch.setenv('PATH', str(empty))
            assert run.close() == []
            assert len(_records(registry_dir(tmp_path))) == 1
        finally:
            kill_if_alive(orphan)

    @pytest.mark.parametrize('watchdog_first', [False, True], ids=['close-only', 'after-watchdog'])
    def test_a_scope_close_cannot_stop_keeps_the_record_for_the_dead_run_sweep(
        self, watchdog_first: bool, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
        caplog: pytest.LogCaptureFixture,
    ):
        caplog.set_level(logging.WARNING, logger=_REGISTRY_LOGGER)
        directory = registry_dir(tmp_path / 'worktrees')
        run = ScopeRun.open(directory, project='proj-a')
        unit, orphan = _start_orphaned_scope(run, tmp_path / 'orphan.pid')
        marker = fake_scope_systemd.mark_stuck(unit)
        try:
            if watchdog_first:
                assert run.stop_all(StopCause.WATCHDOG) == []

            assert run.close() == []

            assert len(_records(directory)) == 1
            assert pid_running(orphan)
            assert any(
                unit in r.getMessage() and 'STILL ACTIVE' in r.getMessage()
                for r in caplog.records if r.levelno == logging.WARNING
            )

            marker.unlink()
            stops = reap_dead_runs(directory)

            assert [(s.unit, s.project) for s in stops] == [(unit, 'proj-a')]
            assert wait_pid_gone(orphan)
            assert _records(directory) == []
        finally:
            kill_if_alive(orphan)

    def test_an_unreachable_user_bus_is_not_proof_a_scope_is_gone(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
        caplog: pytest.LogCaptureFixture,
    ):
        caplog.set_level(logging.WARNING, logger=_REGISTRY_LOGGER)
        directory = registry_dir(tmp_path / 'worktrees')
        run = ScopeRun.open(directory, project='proj-a')
        unit, orphan = _start_orphaned_scope(run, tmp_path / 'orphan.pid')
        marker = fake_scope_systemd.mark_unreachable()
        try:
            assert run.close() == []

            assert len(_records(directory)) == 1
            assert pid_running(orphan)
            unconfirmed = [m for m in _warnings(caplog) if unit in m and 'could not be confirmed gone' in m]
            assert unconfirmed, _warnings(caplog)
            assert 'Failed to connect to bus' in unconfirmed[0], unconfirmed
            assert not [m for m in _warnings(caplog) if 'STILL ACTIVE' in m]

            marker.unlink()
            stops = reap_dead_runs(directory)

            assert [(s.unit, s.project) for s in stops] == [(unit, 'proj-a')]
            assert wait_pid_gone(orphan)
            assert _records(directory) == []
        finally:
            kill_if_alive(orphan)

    def test_an_unreachable_user_bus_costs_one_call_per_pass_however_many_scopes(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
    ):
        directory = registry_dir(tmp_path / 'worktrees')
        runs = [ScopeRun.open(directory, project=f'proj-{n}') for n in range(2)]
        started: list[tuple[str, int]] = []
        try:
            for n, run in enumerate(runs):
                for k in range(2):
                    started.append(_start_orphaned_scope(run, tmp_path / f'orphan-{n}-{k}.pid'))
            marker = fake_scope_systemd.mark_unreachable()

            for run in runs:
                assert run.close() == []
            close_calls = len(calls(fake_scope_systemd))
            assert reap_dead_runs(directory) == []
            sweep_calls = len(calls(fake_scope_systemd)) - close_calls

            assert (close_calls, sweep_calls) == (len(runs), 1), calls(fake_scope_systemd)
            assert len(_records(directory)) == len(runs)
            assert all(pid_running(orphan) for _, orphan in started)

            marker.unlink()
            stops = reap_dead_runs(directory)

            assert sorted(s.unit for s in stops) == sorted(unit for unit, _ in started)
            assert all(wait_pid_gone(orphan) for _, orphan in started)
            assert _records(directory) == []
        finally:
            for _, orphan in started:
                kill_if_alive(orphan)


@dataclass(frozen=True)
class _Owner:
    process: subprocess.Popen[str]
    unit: str
    orphan: int


StartOwner = Callable[[Path, str], _Owner]


@pytest.fixture
def scope_owners(
    tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
) -> Iterator[StartOwner]:
    """Start separate processes that each own one orphaned scope; kill them all after."""
    started: list[_Owner] = []

    def start(directory: Path, project: str) -> _Owner:
        pidfile = tmp_path / f'owner-orphan-{len(started)}.pid'
        process = start_scope_owner(
            directory, project, pidfile, {**os.environ, 'PATH': fake_scope_systemd.path_env()},
        )
        owner = _Owner(process, read_ready_unit(process), read_pidfile(pidfile))
        started.append(owner)
        return owner

    yield start
    for owner in started:
        sigkill_owner(owner.process)
        kill_if_alive(owner.orphan)


def _touched(fake: FakeScopeSystemd, unit: str) -> list[str]:
    return [c for c in calls(fake) if c in _kill_and_stop(unit)]


@pytest.mark.timeout(60)
class TestReapDeadRuns:
    def test_a_dead_owners_scope_is_stopped_and_its_record_removed(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
        scope_owners: StartOwner, caplog: pytest.LogCaptureFixture,
    ):
        caplog.set_level(logging.WARNING, logger=_REGISTRY_LOGGER)
        directory = registry_dir(tmp_path / 'worktrees')
        owner = scope_owners(directory, 'proj-dead')
        sigkill_owner(owner.process)

        stops = reap_dead_runs(directory)

        assert wait_pid_gone(owner.orphan), f'dead run orphan {owner.orphan} survived the sweep'
        assert [(s.unit, s.project) for s in stops] == [(owner.unit, 'proj-dead')]
        assert _records(directory) == []
        warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
        assert any(
            owner.unit in m and 'proj-dead' in m and f'age {stops[0].age_secs:.1f}s' in m
            for m in warnings
        ), warnings

    def test_a_live_owners_scope_is_never_touched(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd, scope_owners: StartOwner,
    ):
        directory = registry_dir(tmp_path / 'worktrees')
        owner = scope_owners(directory, 'proj-live')

        assert reap_dead_runs(directory) == []

        assert _touched(fake_scope_systemd, owner.unit) == []
        assert pid_running(owner.orphan)
        assert len(_records(directory)) == 1

        assert hang_up_owner(owner.process) == 0
        assert wait_pid_gone(owner.orphan), 'the live owner did not stop its own scope on close'

    def test_an_unrecorded_scope_survives_a_sweep_of_a_dead_record(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd, scope_owners: StartOwner,
    ):
        directory = registry_dir(tmp_path / 'worktrees')
        dead = scope_owners(directory, 'proj-dead')
        sigkill_owner(dead.process)
        stranger = fresh_unit()
        launch_scope(stranger, orphan_command(tmp_path / 'stranger.pid'))
        stranger_orphan = read_pidfile(tmp_path / 'stranger.pid')
        try:
            stops = reap_dead_runs(directory)

            assert [s.unit for s in stops] == [dead.unit]
            assert _touched(fake_scope_systemd, stranger) == []
            assert pid_running(stranger_orphan)
        finally:
            kill_if_alive(stranger_orphan)

    def test_an_unkillable_scope_keeps_its_record_for_the_next_sweep(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
        scope_owners: StartOwner, caplog: pytest.LogCaptureFixture,
    ):
        caplog.set_level(logging.WARNING, logger=_REGISTRY_LOGGER)
        directory = registry_dir(tmp_path / 'worktrees')
        owner = scope_owners(directory, 'proj-stuck')
        marker = fake_scope_systemd.mark_stuck(owner.unit)
        sigkill_owner(owner.process)

        assert reap_dead_runs(directory) == []
        assert len(_records(directory)) == 1
        assert any(
            owner.unit in r.getMessage() and 'STILL ACTIVE' in r.getMessage()
            for r in caplog.records if r.levelno == logging.WARNING
        )

        marker.unlink()
        stops = reap_dead_runs(directory)

        assert [s.unit for s in stops] == [owner.unit]
        assert wait_pid_gone(owner.orphan)
        assert _records(directory) == []

    def test_a_settle_wait_on_a_live_owner_is_bounded_and_touches_nothing(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd, scope_owners: StartOwner,
        fake_clock: FakeClock,
    ):
        directory = registry_dir(tmp_path / 'worktrees')
        owner = scope_owners(directory, 'proj-live')

        stops = reap_dead_runs(
            directory, settle_secs=1.0, monotonic=fake_clock.monotonic, sleep=fake_clock.sleep,
        )

        assert stops == []
        assert fake_clock.now == pytest.approx(1.0)
        assert _touched(fake_scope_systemd, owner.unit) == []
        assert pid_running(owner.orphan)

    def test_a_settle_wait_reaps_an_owner_killed_just_before_the_sweep(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd, scope_owners: StartOwner,
        fake_clock: FakeClock,
    ):
        directory = registry_dir(tmp_path / 'worktrees')
        owner = scope_owners(directory, 'proj-dying')
        owner.process.kill()

        def sleep(seconds: float) -> None:
            pid = owner.process.pid
            wait_on_own_time(pid, lambda: exited_unreaped(pid), budget=CHILD_OWN_TIME_BUDGET_SECS)
            fake_clock.sleep(seconds)

        stops = reap_dead_runs(
            directory, settle_secs=5.0, monotonic=fake_clock.monotonic, sleep=sleep,
        )

        assert [s.unit for s in stops] == [owner.unit]
        assert fake_clock.now <= 5.0
        assert wait_pid_gone(owner.orphan)

    def test_a_missing_record_dir_yields_nothing_and_is_not_created(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
    ):
        directory = registry_dir(tmp_path / 'never-used')

        assert reap_dead_runs(directory) == []
        assert not directory.exists()

    def test_a_record_its_creator_never_locked_is_removed_and_stops_nothing(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
    ):
        directory = registry_dir(tmp_path / 'worktrees')
        directory.mkdir(parents=True)
        (directory / f'{"0" * 32}.jsonl').touch()

        assert reap_dead_runs(directory) == []
        assert _records(directory) == []
        live = ScopeRun.open(directory, project='proj-a')
        try:
            assert reap_dead_runs(directory) == []
            assert len(_records(directory)) == 1
        finally:
            live.close()

    def test_a_dead_record_stops_only_its_verify_scopes_and_skips_malformed_lines(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
        caplog: pytest.LogCaptureFixture,
    ):
        caplog.set_level(logging.WARNING, logger=_REGISTRY_LOGGER)
        directory = registry_dir(tmp_path / 'worktrees')
        directory.mkdir(parents=True)
        unit = fresh_unit()
        foreign = 'orchestrator-reify.service'
        record = directory / 'hand-written.jsonl'
        orphan = _launch_orphaned(unit, tmp_path / 'orphan.pid')
        try:
            record.write_text('\n'.join([
                json.dumps({'project': 'proj-hand', 'pid': 1, 'opened_at': 0.0}),
                json.dumps({'unit': unit, 'recorded_at': 0.0}),
                json.dumps({'unit': foreign, 'recorded_at': 0.0}),
                '{"unit": "df-verify-',
            ]) + '\n')

            stops = reap_dead_runs(directory)

            assert [(s.unit, s.project) for s in stops] == [(unit, 'proj-hand')]
            assert wait_pid_gone(orphan)
            assert [c for c in calls(fake_scope_systemd) if foreign in c] == []
            assert any(foreign in m and record.name in m for m in _warnings(caplog)), _warnings(caplog)
            assert any(
                'malformed line 4' in m and record.name in m for m in _warnings(caplog)
            ), _warnings(caplog)
            assert _records(directory) == []
        finally:
            kill_if_alive(orphan)

    def test_a_directory_named_like_a_record_does_not_stop_the_sweep(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd, scope_owners: StartOwner,
    ):
        directory = registry_dir(tmp_path / 'worktrees')
        owner = scope_owners(directory, 'proj-dead')
        sigkill_owner(owner.process)
        impostor = directory / '0.jsonl'
        impostor.mkdir()

        stops = reap_dead_runs(directory)

        assert [s.unit for s in stops] == [owner.unit]
        assert wait_pid_gone(owner.orphan)
        assert impostor.is_dir()


@pytest.mark.timeout(60)
class TestScopeRunBinding:
    def test_record_scope_outside_a_scope_run_does_nothing(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
    ):
        record_scope(fresh_unit())

        assert list(tmp_path.rglob('*.jsonl')) == []
        assert calls(fake_scope_systemd) == []

    def test_a_scope_recorded_inside_the_block_is_stopped_when_it_exits(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
    ):
        directory = registry_dir(tmp_path / 'worktrees')
        orphan = None
        try:
            with scope_run(directory, project='p'):
                unit = fresh_unit()
                record_scope(unit)
                orphan = _launch_orphaned(unit, tmp_path / 'orphan.pid')

            assert wait_pid_gone(orphan)
            assert _records(directory) == []
        finally:
            kill_if_alive(orphan)

    def test_a_block_that_raises_still_stops_its_scopes(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
    ):
        directory = registry_dir(tmp_path / 'worktrees')
        orphan = None
        try:
            with pytest.raises(RuntimeError, match='leg blew up'), scope_run(directory, project='p'):
                unit = fresh_unit()
                record_scope(unit)
                orphan = _launch_orphaned(unit, tmp_path / 'orphan.pid')
                raise RuntimeError('leg blew up')

            assert orphan is not None, 'the block raised before launching its scope'
            assert wait_pid_gone(orphan)
            assert _records(directory) == []
        finally:
            kill_if_alive(orphan)

    def test_the_binding_reaches_tasks_and_threads_and_ends_with_the_block(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
    ):
        directory = registry_dir(tmp_path / 'worktrees')
        units: list[str] = []
        orphans: list[int] = []

        def record_and_launch(name: str) -> None:
            unit = fresh_unit()
            units.append(unit)
            record_scope(unit)
            orphans.append(_launch_orphaned(unit, tmp_path / f'{name}.pid'))

        async def legs() -> None:
            async def in_task() -> None:
                record_and_launch('task')

            await asyncio.gather(in_task())
            await asyncio.to_thread(record_and_launch, 'thread')

        try:
            with scope_run(directory, project='p'):
                asyncio.run(legs())
            record_and_launch('after')

            task_orphan, thread_orphan, after_orphan = orphans
            after_unit = units[-1]
            assert wait_pid_gone(task_orphan), 'a scope recorded in an asyncio task survived'
            assert wait_pid_gone(thread_orphan), 'a scope recorded in to_thread survived'
            assert [c for c in calls(fake_scope_systemd) if after_unit in c] == [], (
                'record_scope after the block reached the closed run'
            )
            assert pid_running(after_orphan)
        finally:
            for orphan in orphans:
                kill_if_alive(orphan)

    def test_entering_reaps_dead_runs_but_not_live_ones(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd, scope_owners: StartOwner,
    ):
        directory = registry_dir(tmp_path / 'worktrees')
        dead = scope_owners(directory, 'proj-dead')
        live = scope_owners(directory, 'proj-live')
        sigkill_owner(dead.process)

        with scope_run(directory, project='p'):
            dead_gone_in_body = wait_pid_gone(dead.orphan)
            live_alive_in_body = pid_running(live.orphan)
            records_in_body = len(_records(directory))

        assert dead_gone_in_body, f'dead run orphan {dead.orphan} outlived entering scope_run'
        assert live_alive_in_body, 'entering scope_run touched a live run'
        assert records_in_body == 2, "expected the live run's record and this run's own"
        assert _touched(fake_scope_systemd, live.unit) == []

    @pytest.mark.skipif(os.geteuid() == 0, reason='root lists a directory it has no read bit on')
    def test_a_failing_dead_run_sweep_does_not_stop_the_run_from_starting(
        self, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
        caplog: pytest.LogCaptureFixture,
    ):
        caplog.set_level(logging.WARNING, logger=_REGISTRY_LOGGER)
        directory = registry_dir(tmp_path / 'worktrees')
        directory.mkdir(parents=True)
        directory.chmod(0o300)
        orphan = None
        try:
            with scope_run(directory, project='p'):
                unit = fresh_unit()
                record_scope(unit)
                orphan = _launch_orphaned(unit, tmp_path / 'orphan.pid')

            assert wait_pid_gone(orphan), f'orphan {orphan} outlived the run'
            assert any(
                str(directory) in m and 'PermissionError' in m for m in _warnings(caplog)
            ), _warnings(caplog)
        finally:
            directory.chmod(0o700)
            kill_if_alive(orphan)
