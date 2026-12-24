"""Tests for shared.fleet_coordination: the one home of fleet state paths and lease ages.

Contract: plans/review-all-s24-fleet-watchdog-and-redeploy-coordination-prd.md C1, C2 and C5.
"""

from __future__ import annotations

import dataclasses
import json
import logging
import os
import shutil
import subprocess
import sys
import time
from collections.abc import Sequence
from pathlib import Path
from types import MappingProxyType

import pytest

import shared.fleet_coordination as fleet_coordination
from shared.fleet_coordination import (
    FLEET_DEPLOY_CLOCK,
    FM_DEPLOY_CLOCK,
    FM_DRAIN_MAX_WAIT_SECS,
    FM_ON_MERGE_CLOCK,
    FM_ON_MERGE_MIN_INTERVAL_SECS,
    HEARTBEAT_DIR,
    LEASE_MAX_AGE_SECS,
    PROTECTED_FILES,
    REDEPLOY_LEASE,
    SUPERVISION_STATE,
    WATCH_CLOSURE,
    Acquired,
    FleetFile,
    Lease,
    LeaseReading,
    LeaseState,
    Refused,
    SweepLockNotHeld,
    Tier,
    acquire,
    classify,
    deploy_clock,
    describe,
    fleet_home,
    lease_max_age_secs,
    read_leases,
    release,
    report_line,
    resolve,
    set_current_units,
    sweep_held,
    sweep_lock,
)
from shared.project_layout import default_project_root
from shared.testing_fleet_lease import hold_sweep_lock, write_lease_body
from shared.testing_git_checkout import add_linked_worktree, git_main_repo
from shared.testing_own_time import run_on_own_time

pytestmark = [pytest.mark.whole_tree_guard, pytest.mark.medium]

_SHARED_SRC = Path(__file__).resolve().parents[1] / 'src'
_CHILD_INTERPRETER_BUDGET_S = 15
_SYSTEM_PYTHON = Path('/usr/bin/python3')
_LOGGER = 'shared.fleet_coordination'


class TestTable:
    def test_deploy_clocks(self) -> None:
        assert FleetFile(
            'data/orchestrator/last_redeploy_orchestrator.json', 'ORCH_FLEET_DEPLOY_CLOCK', False
        ) == FLEET_DEPLOY_CLOCK
        assert FleetFile(
            'data/fused-memory/last_redeploy_fused_memory.json', 'FM_DEPLOY_CLOCK', False
        ) == FM_DEPLOY_CLOCK

    def test_fm_on_merge_clock_is_change_detected(self) -> None:
        assert FleetFile(
            'data/fused-memory/last_on_merge_restart_fused_memory.json', 'FM_ON_MERGE_CLOCK', False
        ) == FM_ON_MERGE_CLOCK

    def test_fm_on_merge_min_interval_is_four_hours(self) -> None:
        assert FM_ON_MERGE_MIN_INTERVAL_SECS == 14400

    def test_fm_drain_max_wait_is_two_hours(self) -> None:
        assert FM_DRAIN_MAX_WAIT_SECS == 7200

    def test_watch_closure_is_a_read_only_row_per_tier(self) -> None:
        assert isinstance(WATCH_CLOSURE, MappingProxyType)
        assert set(WATCH_CLOSURE) == set(Tier)
        for row in WATCH_CLOSURE.values():
            assert isinstance(row, tuple)
            assert all(isinstance(entry, str) for entry in row)

    def test_redeploy_lease(self) -> None:
        assert FleetFile(
            'data/orchestrator/fleet_redeploy_lease.json', 'ORCH_FLEET_LEASE', True
        ) == REDEPLOY_LEASE

    def test_supervision_state_files(self) -> None:
        assert {key: (f.relpath, f.env_var) for key, f in SUPERVISION_STATE.items()} == {
            'orchestrator-fleet': ('data/orchestrator/watchdog-orchestrator-fleet.json', 'ORCH_WATCHDOG_STATE'),
            'fused-memory': ('data/fused-memory/watchdog-fused-memory.json', 'FM_WATCHDOG_STATE'),
            'dashboard': ('data/dashboard-watchdog/state.json', 'DASHBOARD_WATCHDOG_STATE'),
        }
        assert all(f.redirect_only for f in SUPERVISION_STATE.values())

    def test_supervision_state_is_a_read_only_view(self) -> None:
        assert isinstance(SUPERVISION_STATE, MappingProxyType)

    def test_every_tier_has_a_supervision_state_file(self) -> None:
        assert all(tier.value in SUPERVISION_STATE for tier in Tier)

    def test_protected_files_order(self) -> None:
        assert (
            FLEET_DEPLOY_CLOCK,
            FM_DEPLOY_CLOCK,
            FM_ON_MERGE_CLOCK,
            REDEPLOY_LEASE,
            *SUPERVISION_STATE.values(),
        ) == PROTECTED_FILES

    def test_heartbeat_dir(self) -> None:
        assert HEARTBEAT_DIR.relpath == 'data/fleet'
        assert HEARTBEAT_DIR.env_var == 'ORCH_FLEET_DIR'

    def test_relpaths_and_env_vars_are_pairwise_distinct(self) -> None:
        files = (*PROTECTED_FILES, HEARTBEAT_DIR)
        assert len({f.relpath for f in files}) == len(files)
        assert len({f.env_var for f in files}) == len(files)

    @pytest.mark.parametrize('field', [f.name for f in dataclasses.fields(FleetFile)])
    def test_fleet_file_is_frozen(self, field: str) -> None:
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(FLEET_DEPLOY_CLOCK, field, 'elsewhere')


class TestResolve:
    def test_a_non_empty_override_is_returned_verbatim(self) -> None:
        environ = {REDEPLOY_LEASE.env_var: 'relative/lease.json'}
        assert resolve(REDEPLOY_LEASE, environ) == Path('relative/lease.json')

    def test_an_empty_override_gives_the_default(self) -> None:
        environ = {REDEPLOY_LEASE.env_var: ''}
        assert resolve(REDEPLOY_LEASE, environ) == fleet_home() / REDEPLOY_LEASE.relpath

    def test_a_missing_override_gives_the_default(self) -> None:
        assert resolve(HEARTBEAT_DIR, {}) == fleet_home() / HEARTBEAT_DIR.relpath

    def test_fleet_home_is_the_main_checkout(self) -> None:
        assert fleet_home() == default_project_root()

    def test_deploy_clock_per_tier(self) -> None:
        assert deploy_clock(Tier.ORCHESTRATOR_FLEET) == FLEET_DEPLOY_CLOCK
        assert deploy_clock(Tier.FUSED_MEMORY) == FM_DEPLOY_CLOCK
        assert FLEET_DEPLOY_CLOCK != FM_DEPLOY_CLOCK


_LEASE_AGE_ENV = {
    Tier.ORCHESTRATOR_FLEET: 'ORCH_FLEET_LEASE_MAX_AGE_SECS',
    Tier.FUSED_MEMORY: 'FM_LEASE_MAX_AGE_SECS',
}


class TestLeaseMaxAge:
    def test_defaults(self) -> None:
        assert LEASE_MAX_AGE_SECS == {Tier.ORCHESTRATOR_FLEET: 14400, Tier.FUSED_MEMORY: 7800}

    def test_the_fm_lease_outlives_the_longest_drain_restart(self) -> None:
        escalation_submit_bound = 60
        fused_memory_stop_timeout = 90
        health_wait = 30
        longest_drain_restart = (
            FM_DRAIN_MAX_WAIT_SECS + escalation_submit_bound + fused_memory_stop_timeout + health_wait
        )
        assert LEASE_MAX_AGE_SECS[Tier.FUSED_MEMORY] >= longest_drain_restart

    @pytest.mark.parametrize('tier', list(Tier))
    def test_no_override_gives_the_default(self, tier: Tier) -> None:
        assert lease_max_age_secs(tier, {}) == LEASE_MAX_AGE_SECS[tier]

    @pytest.mark.parametrize('tier', list(Tier))
    def test_a_valid_override_wins_for_its_own_tier_only(self, tier: Tier) -> None:
        environ = {_LEASE_AGE_ENV[tier]: '42'}
        assert lease_max_age_secs(tier, environ) == 42
        (other,) = (t for t in Tier if t is not tier)
        assert lease_max_age_secs(other, environ) == LEASE_MAX_AGE_SECS[other]

    @pytest.mark.parametrize('tier', list(Tier))
    @pytest.mark.parametrize('raw', ['abc', '1.5', '0', '-5'])
    def test_a_rejected_override_warns_and_gives_the_default(
        self, tier: Tier, raw: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        env_var = _LEASE_AGE_ENV[tier]
        with caplog.at_level(logging.WARNING, logger=_LOGGER):
            assert lease_max_age_secs(tier, {env_var: raw}) == LEASE_MAX_AGE_SECS[tier]
        records = [r for r in caplog.records if r.name == _LOGGER]
        assert len(records) == 1
        assert records[0].levelno == logging.WARNING
        message = records[0].getMessage()
        assert env_var in message
        assert repr(raw) in message

    @pytest.mark.parametrize('tier', list(Tier))
    def test_an_empty_override_gives_the_default_silently(
        self, tier: Tier, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.DEBUG, logger=_LOGGER):
            assert lease_max_age_secs(tier, {_LEASE_AGE_ENV[tier]: ''}) == LEASE_MAX_AGE_SECS[tier]
        assert [r for r in caplog.records if r.name == _LOGGER] == []


class TestCliInProcess:
    @pytest.fixture(autouse=True)
    def _overrides(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
        for f in (FLEET_DEPLOY_CLOCK, FM_DEPLOY_CLOCK, REDEPLOY_LEASE, HEARTBEAT_DIR):
            monkeypatch.setenv(f.env_var, str(tmp_path / f.relpath))

    @pytest.mark.parametrize(
        ('argv', 'file'),
        [
            (['path', 'lease'], REDEPLOY_LEASE),
            (['path', 'heartbeat-dir'], HEARTBEAT_DIR),
            (['path', 'deploy-clock', '--tier', 'orchestrator-fleet'], FLEET_DEPLOY_CLOCK),
            (['path', 'deploy-clock', '--tier', 'fused-memory'], FM_DEPLOY_CLOCK),
        ],
    )
    def test_path_prints_the_resolved_path(
        self, argv: list[str], file: FleetFile, capsys: pytest.CaptureFixture[str]
    ) -> None:
        assert fleet_coordination.main(argv) == 0
        assert capsys.readouterr().out == f'{resolve(file)}\n'

    @pytest.mark.parametrize('tier', list(Tier))
    def test_path_sweep_lock_prints_the_tiers_lock(
        self, tier: Tier, capsys: pytest.CaptureFixture[str]
    ) -> None:
        assert fleet_coordination.main(['path', 'sweep-lock', '--tier', tier.value]) == 0
        assert capsys.readouterr().out == f'{sweep_lock(tier)}\n'

    @pytest.mark.parametrize(
        ('argv', 'named'),
        [
            (['path', 'nope'], 'nope'),
            (['path', 'deploy-clock', '--tier', 'bogus'], 'bogus'),
            (['path', 'deploy-clock'], '--tier'),
            (['path', 'sweep-lock'], '--tier'),
            (['path', 'lease', '--tier', 'orchestrator-fleet'], '--tier'),
            (['path', 'heartbeat-dir', '--tier', 'fused-memory'], '--tier'),
        ],
    )
    def test_a_usage_error_exits_2_naming_the_argument(
        self, argv: list[str], named: str, capsys: pytest.CaptureFixture[str]
    ) -> None:
        with pytest.raises(SystemExit) as excinfo:
            fleet_coordination.main(argv)
        assert excinfo.value.code == 2
        assert named in capsys.readouterr().err


def _run_cli(
    shared_src: Path, cwd: Path, environ: dict[str, str], argv: Sequence[str] = ('path', 'lease')
) -> subprocess.CompletedProcess[str]:
    env = {**environ, 'PYTHONPATH': str(shared_src)}
    return run_on_own_time(
        [sys.executable, '-m', 'shared.fleet_coordination', *argv],
        budget=_CHILD_INTERPRETER_BUDGET_S,
        env=env,
        cwd=cwd,
    )


def _environ_without_lease_override() -> dict[str, str]:
    environ = dict(os.environ)
    environ.pop(REDEPLOY_LEASE.env_var, None)
    return environ


class TestCliSubprocess:
    def test_default_matches_the_in_process_resolve(self, tmp_path: Path) -> None:
        proc = _run_cli(_SHARED_SRC, tmp_path, _environ_without_lease_override())
        assert proc.returncode == 0, proc.stderr
        assert proc.stdout == f'{resolve(REDEPLOY_LEASE, {})}\n'

    def test_override_matches_the_in_process_resolve(self, tmp_path: Path) -> None:
        override = str(tmp_path / 'lease.json')
        environ = {**_environ_without_lease_override(), REDEPLOY_LEASE.env_var: override}
        proc = _run_cli(_SHARED_SRC, tmp_path, environ)
        assert proc.returncode == 0, proc.stderr
        assert proc.stdout == f'{resolve(REDEPLOY_LEASE, {REDEPLOY_LEASE.env_var: override})}\n'


class TestDrainCli:
    def test_max_wait_prints_the_drain_bound(self, capsys: pytest.CaptureFixture[str]) -> None:
        assert fleet_coordination.main(['drain', 'max-wait']) == 0
        assert capsys.readouterr().out == f'{FM_DRAIN_MAX_WAIT_SECS}\n'

    @pytest.mark.parametrize(
        'argv',
        [['drain'], ['drain', 'bogus'], ['drain', 'max-wait', '--tier', 'fused-memory']],
    )
    def test_usage_errors_exit_2(self, argv: list[str]) -> None:
        with pytest.raises(SystemExit) as excinfo:
            fleet_coordination.main(argv)
        assert excinfo.value.code == 2

    def test_max_wait_through_a_subprocess(self, tmp_path: Path) -> None:
        proc = _run_cli(_SHARED_SRC, tmp_path, dict(os.environ), ('drain', 'max-wait'))
        assert proc.returncode == 0, proc.stderr
        assert proc.stdout == f'{FM_DRAIN_MAX_WAIT_SECS}\n'


def test_cli_from_a_linked_worktree_answers_the_main_checkout(tmp_path: Path) -> None:
    main_repo = git_main_repo(tmp_path.resolve() / 'main')
    linked = add_linked_worktree(main_repo, main_repo / '.worktrees' / 'wt', 'wt')
    linked_src = linked / 'shared' / 'src'
    shutil.copytree(
        _SHARED_SRC / 'shared', linked_src / 'shared', ignore=shutil.ignore_patterns('__pycache__')
    )
    proc = _run_cli(linked_src, tmp_path, _environ_without_lease_override())
    assert proc.returncode == 0, proc.stderr
    assert proc.stdout == f'{main_repo / "data" / "orchestrator" / "fleet_redeploy_lease.json"}\n'


_PURITY_PROBE = """
import json, sys
sys.path.insert(0, sys.argv[1])
before = set(sys.modules)
import shared.fleet_coordination
added = {name.partition('.')[0] for name in set(sys.modules) - before}
print(json.dumps(sorted(n for n in added if n not in sys.stdlib_module_names and n != 'shared')))
"""


def test_imports_under_the_system_interpreter_loading_no_third_party_module() -> None:
    if not _SYSTEM_PYTHON.exists():
        pytest.skip(f'{_SYSTEM_PYTHON} is absent; PURE_STDLIB_LEAVES covers the venv interpreter')
    proc = run_on_own_time(
        [str(_SYSTEM_PYTHON), '-I', '-c', _PURITY_PROBE, str(_SHARED_SRC)],
        budget=_CHILD_INTERPRETER_BUDGET_S,
    )
    assert proc.returncode == 0, proc.stderr
    assert json.loads(proc.stdout) == []


_NOW = 1_800_000_000.0


def _lease_env(tmp_path: Path, **extra: str) -> dict[str, str]:
    return {REDEPLOY_LEASE.env_var: str(tmp_path / 'lease.json'), **extra}


def _entry(pid: int, started_ts: float | str, *units: str) -> dict[str, object]:
    return {'pid': pid, 'started_ts': started_ts, 'current_units': list(units)}


def _keyed(**entries: dict[str, object]) -> dict[str, object]:
    return {'schema': 1, 'tiers': {tier.replace('_', '-'): e for tier, e in entries.items()}}


def _legacy(pid: int, started_ts: float, unit: str = 'orchestrator-x.service') -> dict[str, object]:
    return {'pid': pid, 'started_ts': started_ts, 'current_unit': unit}


def _reliably_dead_pid() -> int:
    """A pid that has exited AND been reaped, so it names no live process."""
    proc = subprocess.Popen([sys.executable, '-c', ''])
    proc.wait()
    assert not Path(f'/proc/{proc.pid}').exists(), f'pid {proc.pid} still has a /proc entry'
    return proc.pid


class TestSweepLockPath:
    @pytest.mark.parametrize('tier', list(Tier))
    def test_is_the_lease_path_with_a_tier_suffix(self, tier: Tier, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        assert sweep_lock(tier, env) == Path(f'{resolve(REDEPLOY_LEASE, env)}.{tier.value}.sweep.lock')

    def test_each_tier_has_its_own_lock(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        assert sweep_lock(Tier.ORCHESTRATOR_FLEET, env) != sweep_lock(Tier.FUSED_MEMORY, env)


class TestSweepHeld:
    def test_a_missing_lock_file_is_not_held_and_is_not_created(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        log: list[str] = []
        assert sweep_held(Tier.ORCHESTRATOR_FLEET, env, log=log.append) is False
        assert not sweep_lock(Tier.ORCHESTRATOR_FLEET, env).exists()
        assert log == []

    @pytest.mark.parametrize('tier', list(Tier))
    def test_held_while_another_description_holds_it_and_free_after(
        self, tier: Tier, tmp_path: Path
    ) -> None:
        env = _lease_env(tmp_path)
        log: list[str] = []
        with hold_sweep_lock(tier, env):
            assert sweep_held(tier, env, log=log.append) is True
        assert sweep_held(tier, env, log=log.append) is False
        assert log == []

    @pytest.mark.parametrize('tier', list(Tier))
    def test_holding_one_tier_never_holds_the_other(self, tier: Tier, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        (other,) = (t for t in Tier if t is not tier)
        log: list[str] = []
        with hold_sweep_lock(tier, env):
            assert sweep_held(other, env, log=log.append) is False

    def test_an_unexpected_os_error_warns_once_and_reads_not_held(self, tmp_path: Path) -> None:
        blocker = tmp_path / 'not-a-dir'
        blocker.write_text('')
        env = {REDEPLOY_LEASE.env_var: str(blocker / 'lease.json')}
        log: list[str] = []
        assert sweep_held(Tier.FUSED_MEMORY, env, log=log.append) is False
        assert len(log) == 1
        assert str(sweep_lock(Tier.FUSED_MEMORY, env)) in log[0]


class TestReadLeases:
    def test_a_keyed_body_gives_one_lease_per_tier(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        write_lease_body(env, _keyed(
            orchestrator_fleet=_entry(11, 100.0, 'a.service', 'b.service'),
            fused_memory=_entry(22, 200.0),
        ))
        log: list[str] = []
        assert read_leases(env, log=log.append) == {
            Tier.ORCHESTRATOR_FLEET: Lease(Tier.ORCHESTRATOR_FLEET, 11, 100.0, ('a.service', 'b.service')),
            Tier.FUSED_MEMORY: Lease(Tier.FUSED_MEMORY, 22, 200.0, ()),
        }
        assert log == []

    def test_a_legacy_body_reads_as_the_orchestrator_fleet_entry(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        write_lease_body(env, _legacy(33, 300.0, 'orchestrator-df.service'))
        assert read_leases(env, log=[].append) == {
            Tier.ORCHESTRATOR_FLEET: Lease(Tier.ORCHESTRATOR_FLEET, 33, 300.0, ('orchestrator-df.service',)),
        }

    def test_a_missing_file_is_empty_and_silent(self, tmp_path: Path) -> None:
        log: list[str] = []
        assert read_leases(_lease_env(tmp_path), log=log.append) == {}
        assert log == []

    @pytest.mark.parametrize(
        'body',
        [
            '{not json',
            '[1, 2]',
            json.dumps(_keyed(orchestrator_fleet={'pid': '11', 'started_ts': 100.0, 'current_units': []})),
        ],
        ids=['corrupt', 'non-object', 'non-int-pid'],
    )
    def test_a_bad_body_or_entry_warns_once_naming_the_path(self, body: str, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        path = write_lease_body(env, body)
        log: list[str] = []
        assert read_leases(env, log=log.append) == {}
        assert len(log) == 1
        assert str(path) in log[0]


_MAX = LEASE_MAX_AGE_SECS[Tier.ORCHESTRATOR_FLEET]
_OF = Tier.ORCHESTRATOR_FLEET


class TestClassify:
    def _classify(self, env: dict[str, str], log: list[str], tier: Tier = _OF) -> LeaseReading:
        return classify(tier, now=_NOW, environ=env, log=log.append)

    def test_lock_free_and_no_file_is_none(self, tmp_path: Path) -> None:
        assert self._classify(_lease_env(tmp_path), []) == LeaseReading(LeaseState.NONE, None, False)

    def test_lock_free_with_a_keyed_entry_is_holder_gone(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        write_lease_body(env, _keyed(orchestrator_fleet=_entry(11, _NOW - 10, 'a.service')))
        reading = self._classify(env, [])
        assert reading == LeaseReading(
            LeaseState.HOLDER_GONE, Lease(_OF, 11, _NOW - 10, ('a.service',)), False
        )

    def test_held_with_no_entry_is_live_with_no_lease(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        with hold_sweep_lock(_OF, env):
            reading = self._classify(env, [])
        assert reading == LeaseReading(LeaseState.LIVE, None, True)
        assert describe(None, now=_NOW) == 'holder entry not yet written'

    @pytest.mark.parametrize(
        ('age', 'state'),
        [(10.0, LeaseState.LIVE), (float(_MAX), LeaseState.OVERRUN), (-5.0, LeaseState.FUTURE_DATED)],
    )
    def test_held_with_an_entry_is_judged_by_age(
        self, age: float, state: LeaseState, tmp_path: Path
    ) -> None:
        env = _lease_env(tmp_path)
        write_lease_body(env, _keyed(orchestrator_fleet=_entry(11, _NOW - age, 'a.service')))
        with hold_sweep_lock(_OF, env):
            reading = self._classify(env, [])
        assert reading == LeaseReading(state, Lease(_OF, 11, _NOW - age, ('a.service',)), True)

    @pytest.mark.parametrize(
        'body',
        ['{not json', '{"schema": 1, "tiers": {"orchestrator-fleet": '
         '{"pid": 11, "started_ts": NaN, "current_units": []}}}'],
        ids=['corrupt', 'nan-started-ts'],
    )
    def test_held_with_an_unusable_body_is_unreadable_and_warns_once(
        self, body: str, tmp_path: Path
    ) -> None:
        env = _lease_env(tmp_path)
        write_lease_body(env, body)
        log: list[str] = []
        with hold_sweep_lock(_OF, env):
            reading = self._classify(env, log)
        assert reading == LeaseReading(LeaseState.UNREADABLE, None, True)
        assert len(log) == 1

    def test_lock_free_with_a_corrupt_body_is_unreadable_not_held(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        write_lease_body(env, '{not json')
        log: list[str] = []
        assert self._classify(env, log) == LeaseReading(LeaseState.UNREADABLE, None, False)
        assert len(log) == 1

    def test_the_max_age_override_moves_the_overrun_boundary(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path, ORCH_FLEET_LEASE_MAX_AGE_SECS='100')
        write_lease_body(env, _keyed(orchestrator_fleet=_entry(11, _NOW - 150)))
        with hold_sweep_lock(_OF, env):
            assert self._classify(env, []).state is LeaseState.OVERRUN
            assert self._classify(_lease_env(tmp_path), []).state is LeaseState.LIVE

    def test_a_legacy_entry_with_a_live_pid_is_live_and_held(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        write_lease_body(env, _legacy(os.getpid(), _NOW - 10, 'orchestrator-df.service'))
        assert self._classify(env, []) == LeaseReading(
            LeaseState.LIVE, Lease(_OF, os.getpid(), _NOW - 10, ('orchestrator-df.service',)), True
        )

    @pytest.mark.parametrize('pid_kind', ['reaped', 'too-large-for-pid_t'])
    def test_a_legacy_entry_with_a_dead_pid_is_holder_gone(self, pid_kind: str, tmp_path: Path) -> None:
        pid = _reliably_dead_pid() if pid_kind == 'reaped' else 2**70
        env = _lease_env(tmp_path)
        write_lease_body(env, _legacy(pid, _NOW - 10))
        reading = self._classify(env, [])
        assert (reading.state, reading.held) == (LeaseState.HOLDER_GONE, False)
        assert reading.lease is not None and reading.lease.pid == pid

    @pytest.mark.parametrize(
        ('age', 'state'), [(float(_MAX), LeaseState.EXPIRED), (-5.0, LeaseState.FUTURE_DATED)]
    )
    def test_a_legacy_entry_out_of_its_age_window_is_not_held(
        self, age: float, state: LeaseState, tmp_path: Path
    ) -> None:
        env = _lease_env(tmp_path)
        write_lease_body(env, _legacy(os.getpid(), _NOW - age))
        reading = self._classify(env, [])
        assert (reading.state, reading.held) == (state, False)

    def test_a_legacy_body_is_no_fused_memory_entry(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        write_lease_body(env, _legacy(os.getpid(), _NOW - 10))
        assert self._classify(env, [], Tier.FUSED_MEMORY) == LeaseReading(LeaseState.NONE, None, False)


class TestDescribeAndReportLine:
    def test_describe_names_tier_pid_units_and_age(self) -> None:
        lease = Lease(_OF, 42, _NOW - 120, ('a.service', 'b.service'))
        assert describe(lease, now=_NOW) == 'tier orchestrator-fleet, pid 42, units a.service b.service, age 120s'

    def test_describe_renders_no_units_as_a_dash(self) -> None:
        lease = Lease(Tier.FUSED_MEMORY, 7, _NOW - 3, ())
        assert describe(lease, now=_NOW) == 'tier fused-memory, pid 7, units -, age 3s'

    def test_report_line_for_no_lease(self, tmp_path: Path) -> None:
        line = report_line(_OF, now=_NOW, environ=_lease_env(tmp_path), log=[].append)
        assert line.startswith('FLEET-LEASE: orchestrator-fleet none')

    def test_report_line_carries_the_entry_description(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        write_lease_body(env, _keyed(fused_memory=_entry(9, _NOW - 60, 'fused-memory.service')))
        with hold_sweep_lock(Tier.FUSED_MEMORY, env):
            line = report_line(Tier.FUSED_MEMORY, now=_NOW, environ=env, log=[].append)
        assert line.startswith('FLEET-LEASE: fused-memory live')
        assert describe(Lease(Tier.FUSED_MEMORY, 9, _NOW - 60, ('fused-memory.service',)), now=_NOW) in line


_FM = Tier.FUSED_MEMORY


def _body(env: dict[str, str]) -> dict[str, object]:
    return json.loads(resolve(REDEPLOY_LEASE, env).read_text())


def _bytes(env: dict[str, str]) -> bytes | None:
    path = resolve(REDEPLOY_LEASE, env)
    return path.read_bytes() if path.exists() else None


class TestAcquire:
    def test_without_the_sweep_lock_raises_naming_tier_and_lock(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        with pytest.raises(SweepLockNotHeld) as excinfo:
            acquire(_OF, pid=11, now=_NOW, environ=env, log=[].append)
        assert _OF.value in str(excinfo.value)
        assert str(sweep_lock(_OF, env)) in str(excinfo.value)
        assert _bytes(env) is None

    def test_without_the_sweep_lock_leaves_an_existing_body_byte_identical(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        write_lease_body(env, _keyed(fused_memory=_entry(5, _NOW - 1)))
        before = _bytes(env)
        with pytest.raises(SweepLockNotHeld):
            acquire(_OF, pid=11, now=_NOW, environ=env, log=[].append)
        assert _bytes(env) == before

    def test_both_tiers_record_side_by_side(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        log: list[str] = []
        with hold_sweep_lock(_OF, env), hold_sweep_lock(_FM, env):
            first = acquire(_OF, pid=11, units=('a.service',), now=_NOW, environ=env, log=log.append)
            second = acquire(_FM, pid=22, now=_NOW + 1, environ=env, log=log.append)
        assert first == Acquired(Lease(_OF, 11, _NOW, ('a.service',)), None)
        assert second == Acquired(Lease(_FM, 22, _NOW + 1, ()), None)
        assert _body(env) == _keyed(
            orchestrator_fleet=_entry(11, _NOW, 'a.service'), fused_memory=_entry(22, _NOW + 1)
        )
        assert log == []

    def test_an_entry_a_gone_holder_left_is_displaced_with_a_warning(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        write_lease_body(env, _keyed(orchestrator_fleet=_entry(99, _NOW - 50, 'x.service')))
        log: list[str] = []
        with hold_sweep_lock(_OF, env):
            result = acquire(_OF, pid=11, now=_NOW, environ=env, log=log.append)
        old = Lease(_OF, 99, _NOW - 50, ('x.service',))
        assert result == Acquired(Lease(_OF, 11, _NOW, ()), old)
        assert len(log) == 1
        assert describe(old, now=_NOW) in log[0]

    def test_a_corrupt_body_is_rewritten_with_a_warning_carrying_its_length(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        write_lease_body(env, '{garbage!')
        log: list[str] = []
        with hold_sweep_lock(_OF, env):
            result = acquire(_OF, pid=11, now=_NOW, environ=env, log=log.append)
        assert result == Acquired(Lease(_OF, 11, _NOW, ()), None)
        assert _body(env) == _keyed(orchestrator_fleet=_entry(11, _NOW))
        assert any('9 bytes' in line for line in log)

    def test_a_live_legacy_entry_refuses_the_orchestrator_fleet(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        write_lease_body(env, _legacy(os.getpid(), _NOW - 30, 'orchestrator-df.service'))
        before = _bytes(env)
        with hold_sweep_lock(_OF, env):
            result = acquire(_OF, pid=11, now=_NOW, environ=env, log=[].append)
        assert result == Refused(Lease(_OF, os.getpid(), _NOW - 30, ('orchestrator-df.service',)), 30.0)
        assert _bytes(env) == before

    def test_a_dead_legacy_entry_is_displaced_and_its_keys_dropped(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        dead = _reliably_dead_pid()
        write_lease_body(env, _legacy(dead, _NOW - 30, 'orchestrator-df.service'))
        with hold_sweep_lock(_OF, env):
            result = acquire(_OF, pid=11, now=_NOW, environ=env, log=[].append)
        assert result == Acquired(
            Lease(_OF, 11, _NOW, ()), Lease(_OF, dead, _NOW - 30, ('orchestrator-df.service',))
        )
        assert _body(env) == _keyed(orchestrator_fleet=_entry(11, _NOW))

    def test_fused_memory_never_displaces_a_live_legacy_orchestrator_entry(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        write_lease_body(env, _legacy(os.getpid(), _NOW - 30))
        with hold_sweep_lock(_FM, env):
            result = acquire(_FM, pid=22, now=_NOW, environ=env, log=[].append)
        assert result == Acquired(Lease(_FM, 22, _NOW, ()), None)
        reading = classify(_OF, now=_NOW, environ=env, log=[].append)
        assert (reading.state, reading.held) == (LeaseState.LIVE, True)
        assert reading.lease is not None and reading.lease.pid == os.getpid()


class TestSetUnitsAndRelease:
    def _acquired(self, tmp_path: Path) -> dict[str, str]:
        env = _lease_env(tmp_path)
        with hold_sweep_lock(_OF, env), hold_sweep_lock(_FM, env):
            acquire(_OF, pid=11, units=('a.service',), now=_NOW, environ=env, log=[].append)
            acquire(_FM, pid=22, now=_NOW, environ=env, log=[].append)
        return env

    def test_a_non_holder_changes_nothing(self, tmp_path: Path) -> None:
        env = self._acquired(tmp_path)
        before = _bytes(env)
        assert set_current_units(_OF, pid=12, units=('b.service',), environ=env) is False
        assert release(_OF, pid=12, environ=env) is False
        assert _bytes(env) == before

    def test_the_holder_replaces_its_units_and_keeps_started_ts(self, tmp_path: Path) -> None:
        env = self._acquired(tmp_path)
        assert set_current_units(_OF, pid=11, units=('b.service', 'c.service'), environ=env) is True
        assert _body(env) == _keyed(
            orchestrator_fleet=_entry(11, _NOW, 'b.service', 'c.service'), fused_memory=_entry(22, _NOW)
        )

    def test_release_removes_only_the_tier_and_the_last_removes_the_file(self, tmp_path: Path) -> None:
        env = self._acquired(tmp_path)
        assert release(_OF, pid=11, environ=env) is True
        assert _body(env) == _keyed(fused_memory=_entry(22, _NOW))
        assert release(_FM, pid=22, environ=env) is True
        assert _bytes(env) is None

    def test_release_with_no_entry_is_true_and_creates_nothing(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        assert release(_FM, pid=22, environ=env) is True
        assert _bytes(env) is None

    def test_writes_leave_no_temp_sibling(self, tmp_path: Path) -> None:
        env = self._acquired(tmp_path)
        set_current_units(_OF, pid=11, units=('z.service',), environ=env)
        release(_FM, pid=22, environ=env)
        lease = resolve(REDEPLOY_LEASE, env)
        assert sorted(p.name for p in tmp_path.iterdir()) == sorted([
            lease.name,
            f'{lease.name}.lock',
            sweep_lock(_OF, env).name,
            sweep_lock(_FM, env).name,
        ])

    def test_the_holder_writes_while_its_sweep_lock_is_held(self, tmp_path: Path) -> None:
        env = _lease_env(tmp_path)
        with hold_sweep_lock(_OF, env):
            acquire(_OF, pid=11, now=_NOW, environ=env, log=[].append)
            assert set_current_units(_OF, pid=11, units=('a.service',), environ=env) is True
            assert release(_OF, pid=11, environ=env) is True
        assert _bytes(env) is None


class TestLeaseCli:
    @pytest.fixture
    def env(self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> dict[str, str]:
        monkeypatch.setenv(REDEPLOY_LEASE.env_var, str(tmp_path / 'lease.json'))
        monkeypatch.delenv('ORCH_FLEET_LEASE_MAX_AGE_SECS', raising=False)
        monkeypatch.delenv('FM_LEASE_MAX_AGE_SECS', raising=False)
        return _lease_env(tmp_path)

    def test_acquire_under_the_lock_prints_the_recorded_entry(
        self, env: dict[str, str], capsys: pytest.CaptureFixture[str]
    ) -> None:
        with hold_sweep_lock(_OF, env):
            status = fleet_coordination.main(
                ['lease', 'acquire', '--tier', 'orchestrator-fleet', '--pid', '11', '--units', 'a.service']
            )
        assert status == 0
        out = capsys.readouterr().out
        assert out.count('\n') == 1
        tiers = _body(env)['tiers']
        assert isinstance(tiers, dict)
        assert json.loads(out) == tiers['orchestrator-fleet']
        assert json.loads(out)['current_units'] == ['a.service']

    def test_acquire_without_the_lock_exits_2(
        self, env: dict[str, str], capsys: pytest.CaptureFixture[str]
    ) -> None:
        assert fleet_coordination.main(['lease', 'acquire', '--tier', 'fused-memory', '--pid', '11']) == 2
        assert str(sweep_lock(_FM, env)) in capsys.readouterr().err
        assert _bytes(env) is None

    def test_acquire_over_a_live_legacy_entry_exits_75(
        self, env: dict[str, str], capsys: pytest.CaptureFixture[str]
    ) -> None:
        write_lease_body(env, _legacy(os.getpid(), time.time() - 30, 'orchestrator-df.service'))
        before = _bytes(env)
        with hold_sweep_lock(_OF, env):
            status = fleet_coordination.main(['lease', 'acquire', '--tier', 'orchestrator-fleet', '--pid', '11'])
        assert status == 75
        err = capsys.readouterr().err
        assert err.startswith(f'REFUSED: tier orchestrator-fleet, pid {os.getpid()}, units orchestrator-df.service, age ')
        assert _bytes(env) == before

    def test_set_units_is_0_for_the_holder_and_1_otherwise(self, env: dict[str, str]) -> None:
        with hold_sweep_lock(_FM, env):
            acquire(_FM, pid=22, now=_NOW, environ=env, log=[].append)
        assert fleet_coordination.main(
            ['lease', 'set-units', '--tier', 'fused-memory', '--pid', '22', 'fused-memory.service']
        ) == 0
        assert fleet_coordination.main(['lease', 'set-units', '--tier', 'fused-memory', '--pid', '22']) == 0
        assert fleet_coordination.main(['lease', 'set-units', '--tier', 'fused-memory', '--pid', '23', 'x']) == 1

    def test_release_is_0_when_released_or_absent_and_1_for_another_holder(self, env: dict[str, str]) -> None:
        with hold_sweep_lock(_FM, env):
            acquire(_FM, pid=22, now=_NOW, environ=env, log=[].append)
        assert fleet_coordination.main(['lease', 'release', '--tier', 'fused-memory', '--pid', '23']) == 1
        assert fleet_coordination.main(['lease', 'release', '--tier', 'fused-memory', '--pid', '22']) == 0
        assert fleet_coordination.main(['lease', 'release', '--tier', 'fused-memory', '--pid', '22']) == 0

    def test_max_age_prints_the_tier_bound(
        self, env: dict[str, str], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
    ) -> None:
        assert fleet_coordination.main(['lease', 'max-age', '--tier', 'fused-memory']) == 0
        assert capsys.readouterr().out == f'{LEASE_MAX_AGE_SECS[Tier.FUSED_MEMORY]}\n'
        monkeypatch.setenv('FM_LEASE_MAX_AGE_SECS', '77')
        assert fleet_coordination.main(['lease', 'max-age', '--tier', 'fused-memory']) == 0
        assert capsys.readouterr().out == '77\n'

    def test_show_prints_one_line_per_tier_in_enum_order(
        self, env: dict[str, str], capsys: pytest.CaptureFixture[str]
    ) -> None:
        assert fleet_coordination.main(['lease', 'show']) == 0
        assert capsys.readouterr().out.splitlines() == [f'FLEET-LEASE: {t.value} none' for t in Tier]
        assert fleet_coordination.main(['lease', 'show', '--tier', 'fused-memory']) == 0
        assert capsys.readouterr().out.splitlines() == ['FLEET-LEASE: fused-memory none']

    @pytest.mark.parametrize(
        'argv',
        [
            ['lease', 'bogus'],
            ['lease', 'acquire', '--pid', '1'],
            ['lease', 'acquire', '--tier', 'fused-memory'],
            ['lease', 'release', '--tier', 'fused-memory', '--pid', 'abc'],
            ['lease', 'set-units', '--pid', '1'],
            ['lease', 'max-age'],
        ],
    )
    def test_usage_errors_exit_2(self, env: dict[str, str], argv: list[str]) -> None:
        with pytest.raises(SystemExit) as excinfo:
            fleet_coordination.main(argv)
        assert excinfo.value.code == 2

    def test_acquire_through_a_subprocess(self, env: dict[str, str], tmp_path: Path) -> None:
        with hold_sweep_lock(_FM, env):
            proc = _run_cli(
                _SHARED_SRC, tmp_path, {**os.environ, **env},
                ('lease', 'acquire', '--tier', 'fused-memory', '--pid', '4242'),
            )
        assert proc.returncode == 0, proc.stderr
        assert json.loads(proc.stdout)['pid'] == 4242
