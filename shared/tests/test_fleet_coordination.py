"""Tests for shared.fleet_coordination: the one home of fleet state paths and lease ages.

Contract: plans/review-all-s24-fleet-watchdog-and-redeploy-coordination-prd.md C1.
"""

from __future__ import annotations

import dataclasses
import json
import logging
import os
import shutil
import subprocess
import sys
from pathlib import Path
from types import MappingProxyType

import pytest

import shared.fleet_coordination as fleet_coordination
from shared.fleet_coordination import (
    FLEET_DEPLOY_CLOCK,
    FM_DEPLOY_CLOCK,
    HEARTBEAT_DIR,
    LEASE_MAX_AGE_SECS,
    PROTECTED_FILES,
    REDEPLOY_LEASE,
    SUPERVISION_STATE,
    FleetFile,
    Tier,
    deploy_clock,
    fleet_home,
    lease_max_age_secs,
    resolve,
)
from shared.project_layout import default_project_root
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
        assert LEASE_MAX_AGE_SECS == {Tier.ORCHESTRATOR_FLEET: 14400, Tier.FUSED_MEMORY: 3600}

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

    @pytest.mark.parametrize(
        ('argv', 'named'),
        [
            (['path', 'nope'], 'nope'),
            (['path', 'deploy-clock', '--tier', 'bogus'], 'bogus'),
            (['path', 'deploy-clock'], '--tier'),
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


def _run_cli(shared_src: Path, cwd: Path, environ: dict[str, str]) -> subprocess.CompletedProcess[str]:
    env = {**environ, 'PYTHONPATH': str(shared_src)}
    return run_on_own_time(
        [sys.executable, '-m', 'shared.fleet_coordination', 'path', 'lease'],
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


def _git(cwd: Path, *args: str) -> str:
    return subprocess.run(
        ['git', '-C', str(cwd), *args], check=True, capture_output=True, text=True
    ).stdout


@pytest.fixture
def main_repo(tmp_path: Path) -> Path:
    main = tmp_path.resolve() / 'main'
    subprocess.run(['git', 'init', '-q', '-b', 'main', str(main)], check=True, capture_output=True)
    _git(main, 'config', 'user.email', 'fleet-coordination-test@example.com')
    _git(main, 'config', 'user.name', 'Fleet Coordination Test')
    _git(main, 'config', 'commit.gpgsign', 'false')
    _git(main, 'commit', '-q', '--allow-empty', '--no-verify', '-m', 'seed')
    return main


def test_cli_from_a_linked_worktree_answers_the_main_checkout(main_repo: Path, tmp_path: Path) -> None:
    linked = main_repo / '.worktrees' / 'wt'
    _git(main_repo, 'worktree', 'add', '-q', str(linked), '-b', 'wt')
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
