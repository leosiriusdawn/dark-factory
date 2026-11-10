"""A verify run's scope registry stops what the run started (task 7805).

Real processes throughout: the stateful fake ``systemd-run`` / ``systemctl``
from ``_fake_systemd_scopes`` models each scope as its spawn's process group,
so a stopped scope's reparented orphan really dies. Only the public API of
``orchestrator.verify_scope_registry`` is driven.
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
from _fake_systemd_scopes import (
    FakeScopeSystemd,
    calls,
    fresh_unit,
    kill_if_alive,
    launch_scope,
    orphan_command,
    wait_for_pidfile,
    wait_pid_gone,
)
from _fake_systemd_scopes import fake_scope_systemd as fake_scope_systemd

from orchestrator.verify_scope_registry import ScopeRun, StopCause, registry_dir

_REGISTRY_LOGGER = 'orchestrator.verify_scope_registry'


def _kill_and_stop(unit: str) -> list[str]:
    return [f'--user kill --signal=SIGKILL {unit}', f'--user stop {unit}']


def _start_orphaned_scope(run: ScopeRun, pidfile: Path) -> tuple[str, int]:
    unit = fresh_unit()
    run.record(unit)
    launch_scope(unit, orphan_command(pidfile))
    return unit, wait_for_pidfile(pidfile)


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

    @pytest.mark.parametrize('unit', ['orchestrator-reify.service', 'df-verify-x.service'])
    def test_record_refuses_a_name_outside_the_verify_scope_namespace(
        self, unit: str, tmp_path: Path, fake_scope_systemd: FakeScopeSystemd,
    ):
        run = ScopeRun.open(registry_dir(tmp_path), project='proj-a')
        with pytest.raises(ValueError, match=unit.replace('.', r'\.')):
            run.record(unit)
        run.close()
        assert not [c for c in calls(fake_scope_systemd) if ' kill ' in c or ' stop ' in c]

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
        finally:
            kill_if_alive(orphan)
