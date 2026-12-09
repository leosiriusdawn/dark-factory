"""A remote verify run stops the cgroup scopes it started, however it ends (task 7805).

A remote verify host runs no orchestrator, so nothing there sweeps leftover
``df-verify-*.scope`` units at startup. The verify CLI therefore stops every
scope it started when the run ends, and sweeps the scopes of dead runs of the
same project when it starts.

The stateful fake ``systemd-run`` / ``systemctl`` (``_fake_systemd_scopes``)
models a scope as its spawn's process group, so the orphan a leg leaves behind
(reparented to the user manager, outside any /proc walk of the CLI) dies only
if the scope is really stopped.
"""

from __future__ import annotations

import contextlib
import logging
import os
import re
import signal
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from _fake_systemd_scopes import (
    FakeScopeSystemd,
    calls,
    kill_if_alive,
    orphan_command,
    read_ready_unit,
    sigkill_owner,
    start_scope_owner,
    wait_for_pidfile,
    wait_pid_gone,
)
from _fake_systemd_scopes import fake_scope_systemd as fake_scope_systemd
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT
from _task_verify_fixtures import seed_verify_repo, task_verify_spec
from click.testing import CliRunner, Result

import orchestrator.cli as cli_module
import orchestrator.cli_config as cli_config
from orchestrator.cli import main
from orchestrator.config import OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.task_verify_spec import task_spec_to_json
from orchestrator.verify_cancel import (
    WATCHDOG_FIRE_TRIGGER_TOKEN,
    WatchdogTrigger,
    kill_process_tree,
    pgid_file,
)
from orchestrator.verify_runner import result_from_json
from orchestrator.verify_scope_registry import reap_dead_runs, registry_dir

pytestmark = pytest.mark.medium

_FAKE_PGID = 55555
_REPO_SCOPE_KILL = re.compile(
    r'--user kill --signal=SIGKILL df-verify-repo-[0-9a-f]{8}-[0-9a-f]{12}\.scope'
)


def _use_scoped_host_config(monkeypatch: pytest.MonkeyPatch, repo: Path) -> OrchestratorConfig:
    config = OrchestratorConfig(
        project_root=repo, verify_cold_preprovision_command='', verify_use_cgroup_scope=True,
    )
    monkeypatch.setattr(cli_config, 'load_config', lambda _: config)
    return config


def _keep_dispatch_off_the_test_process(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cli_module, 'start_own_process_group', lambda: _FAKE_PGID)
    monkeypatch.setattr(cli_module, 'start_stdin_watchdog', lambda *a, **kw: MagicMock())


def _invoke_verify_task(tmp_path: Path, sha: str, test_command: str, *extra: str) -> Result:
    cfg_file = tmp_path / 'dummy.yaml'
    cfg_file.write_text('')
    spec_json = task_spec_to_json(task_verify_spec(sha, test_command))
    return CliRunner().invoke(main, [
        'verify-task', '--sha', sha, '--spec', spec_json, '--config', str(cfg_file), *extra,
    ])


def _assert_a_repo_scope_was_killed(fake: FakeScopeSystemd) -> None:
    recorded = calls(fake)
    assert any(_REPO_SCOPE_KILL.fullmatch(c) for c in recorded), (
        f'no repo scope was ever killed, so the leg did not run in a scope: {recorded}'
    )


def _invoke_cancel_verify(tmp_path: Path, request_id: str) -> Result:
    cfg_file = tmp_path / 'dummy.yaml'
    cfg_file.write_text('')
    return CliRunner().invoke(
        main, ['cancel-verify', '--request-id', request_id, '--config', str(cfg_file)],
    )


def _records(config: OrchestratorConfig) -> list[Path]:
    return sorted(registry_dir(GitOps(config.git, config.project_root).worktree_base).glob('*.jsonl'))


@pytest.fixture
def verify_repo(tmp_path: Path) -> tuple[Path, str]:
    return seed_verify_repo(tmp_path)


class TestInProcessVerifyTaskStopsItsScopes:
    @pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
    @pytest.mark.parametrize('request_id', [None, 'req-scope'], ids=['no_request_id', 'request_id'])
    def test_a_clean_run_stops_the_scope_its_leg_left_running(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verify_repo: tuple[Path, str],
        fake_scope_systemd: FakeScopeSystemd, request_id: str | None,
    ) -> None:
        repo, head_sha = verify_repo
        config = _use_scoped_host_config(monkeypatch, repo)
        extra: tuple[str, ...] = ()
        if request_id is not None:
            _keep_dispatch_off_the_test_process(monkeypatch)
            extra = ('--request-id', request_id)
        pidfile = tmp_path / 'orphan.pid'
        orphan = None
        try:
            r = _invoke_verify_task(tmp_path, head_sha, orphan_command(pidfile), *extra)
            orphan = wait_for_pidfile(pidfile)

            assert r.exit_code == 0, r.output
            assert result_from_json(r.stdout).passed
            assert wait_pid_gone(orphan), f'the leg orphan {orphan} outlived the verify run'
            _assert_a_repo_scope_was_killed(fake_scope_systemd)
            assert _records(config) == []
        finally:
            kill_if_alive(orphan)

    @pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
    def test_a_run_start_sweeps_a_dead_runs_scopes(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verify_repo: tuple[Path, str],
        fake_scope_systemd: FakeScopeSystemd, caplog: pytest.LogCaptureFixture,
    ) -> None:
        caplog.set_level(logging.WARNING, logger='orchestrator.verify_scope_registry')
        repo, head_sha = verify_repo
        config = _use_scoped_host_config(monkeypatch, repo)
        directory = registry_dir(GitOps(config.git, repo).worktree_base)
        pidfile = tmp_path / 'dead-orphan.pid'
        owner = start_scope_owner(
            directory, str(repo), pidfile, {**os.environ, 'PATH': fake_scope_systemd.path_env()},
        )
        orphan = None
        try:
            unit = read_ready_unit(owner)
            orphan = wait_for_pidfile(pidfile)
            sigkill_owner(owner)

            r = _invoke_verify_task(tmp_path, head_sha, 'true')

            assert r.exit_code == 0, r.output
            assert wait_pid_gone(orphan), f'the dead run orphan {orphan} survived the run start'
            assert _records(config) == []
            assert any(
                unit in m and str(repo) in m and re.search(r'age \d+\.\d+s', m)
                for m in (rec.getMessage() for rec in caplog.records)
            ), [rec.getMessage() for rec in caplog.records]
        finally:
            if owner.poll() is None:
                sigkill_owner(owner)
            kill_if_alive(orphan)


_ORCHESTRATOR_SRC = Path(__file__).resolve().parent.parent / 'src'
_CHILD_EXIT_BOUND_SECS = 60
_LEG_TAIL = 'sleep 300'
# Ignoring SIGTERM keeps the run blocked on its leg until the watchdog's
# SIGKILL, which its os._exit follows at once: the main thread's own
# scope-run close never gets to run first.
_SIGTERM_IGNORING_LEG_TAIL = "trap '' TERM; sleep 300"


def _child_env(fake: FakeScopeSystemd, **overrides: str) -> dict[str, str]:
    """test_cli_verify_task.py's real-subprocess child env, with the fake systemd first on PATH."""
    env = dict(os.environ)
    existing = env.get('PYTHONPATH', '')
    env['PYTHONPATH'] = f'{_ORCHESTRATOR_SRC}{os.pathsep}{existing}' if existing else str(_ORCHESTRATOR_SRC)
    env.pop('ORCH_PROJECT_ROOT', None)
    env.pop('ORCH_VERIFY_COLD_PREPROVISION_COMMAND', None)
    # conftest's autouse _isolate_orch_config pins this to false, and the env
    # outranks the child's yaml: left in place, the leg never runs in a scope.
    env.pop('ORCH_VERIFY_USE_CGROUP_SCOPE', None)
    env['ORCH_WATCHDOG_HEARTBEAT_TIMEOUT_SECS'] = '600'
    env['PATH'] = fake.path_env()
    env.update(overrides)
    return env


def _kill_leftover_scopes(fake: FakeScopeSystemd) -> None:
    """SIGKILL every fake scope's group nothing stopped, so a RED run leaks nothing."""
    for state in fake.state_dir.iterdir():
        if state.suffix == '.stuck':
            continue
        with contextlib.suppress(ValueError, OSError):
            os.killpg(int(state.read_text().strip()), signal.SIGKILL)


class _RealVerifyTask:
    """A real ``verify-task --request-id`` child whose one leg leaves an orphaned scope."""

    def __init__(
        self, tmp_path: Path, repo: Path, head_sha: str, fake: FakeScopeSystemd,
        request_id: str, leg_tail: str, **env_overrides: str,
    ) -> None:
        cfg_file = tmp_path / 'config.yaml'
        cfg_file.write_text(
            f"project_root: {repo}\n"
            "verify_cold_preprovision_command: ''\n"
            'verify_use_cgroup_scope: true\n'
        )
        self.config = OrchestratorConfig(
            project_root=repo, verify_cold_preprovision_command='', verify_use_cgroup_scope=True,
        )
        self.pgid_file = pgid_file(GitOps(self.config.git, repo).worktree_base, request_id)
        self.orphan_pidfile = tmp_path / 'orphan.pid'
        test_command = f'{orphan_command(self.orphan_pidfile)}; {leg_tail}'
        self.child = subprocess.Popen(
            [sys.executable, '-c', 'from orchestrator.cli import main; main()',
             'verify-task', '--sha', head_sha,
             '--spec', task_spec_to_json(task_verify_spec(head_sha, test_command)),
             '--config', str(cfg_file), '--request-id', request_id],
            env=_child_env(fake, **env_overrides),
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )

    def wait_exit(self) -> tuple[int, str]:
        """Wait with the dispatch channel (stdin) still open; the exit code and stderr."""
        try:
            self.child.wait(timeout=_CHILD_EXIT_BOUND_SECS)
        except subprocess.TimeoutExpired:
            pytest.fail(f'verify-task did not exit within {_CHILD_EXIT_BOUND_SECS}s')
        return self.hang_up()

    def hang_up(self) -> tuple[int, str]:
        """Close the dispatch channel (EOF on stdin); the exit code and stderr."""
        try:
            _, stderr = self.child.communicate(timeout=_CHILD_EXIT_BOUND_SECS)
        except subprocess.TimeoutExpired:
            pytest.fail(f'verify-task did not exit within {_CHILD_EXIT_BOUND_SECS}s')
        return self.child.returncode, stderr.decode(errors='replace')


@contextlib.contextmanager
def _real_verify_task(
    tmp_path: Path, verify_repo: tuple[Path, str], fake: FakeScopeSystemd,
    request_id: str, *, leg_tail: str = _LEG_TAIL, **env_overrides: str,
) -> Iterator[tuple[_RealVerifyTask, int]]:
    """Start the child, yield it with its leg's orphan pid, and leave nothing behind."""
    repo, head_sha = verify_repo
    run = _RealVerifyTask(tmp_path, repo, head_sha, fake, request_id, leg_tail, **env_overrides)
    orphan = None
    try:
        orphan = wait_for_pidfile(run.orphan_pidfile)
        yield run, orphan
    finally:
        if run.child.poll() is None:
            kill_process_tree(run.child.pid, backstop_pgid=run.child.pid)
        with contextlib.suppress(subprocess.TimeoutExpired, ValueError):
            run.child.communicate(timeout=10)
        _kill_leftover_scopes(fake)
        kill_if_alive(orphan)


class TestTerminationSignalsStopTheRunsScopes:
    @pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
    @pytest.mark.parametrize('sig', [signal.SIGTERM, signal.SIGHUP], ids=['SIGTERM', 'SIGHUP'])
    def test_a_signalled_run_cleans_up_and_exits_one(
        self, tmp_path: Path, verify_repo: tuple[Path, str],
        fake_scope_systemd: FakeScopeSystemd, sig: signal.Signals,
    ) -> None:
        with _real_verify_task(tmp_path, verify_repo, fake_scope_systemd, 'req-sig') as (run, orphan):
            os.kill(run.child.pid, sig)

            returncode, stderr = run.wait_exit()

            assert returncode == 1, f'exit {returncode}; stderr: {stderr[-3000:]}'
            assert wait_pid_gone(orphan), f'the leg orphan {orphan} outlived the signalled run'
            _assert_a_repo_scope_was_killed(fake_scope_systemd)
            assert _records(run.config) == []
            assert not run.pgid_file.exists()


class TestAFiredWatchdogStopsTheRunsScopes:
    @pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
    def test_stdin_eof_stops_the_scope_the_proc_walk_cannot_reach(
        self, tmp_path: Path, verify_repo: tuple[Path, str],
        fake_scope_systemd: FakeScopeSystemd,
    ) -> None:
        with _real_verify_task(
            tmp_path, verify_repo, fake_scope_systemd, 'req-watchdog',
            leg_tail=_SIGTERM_IGNORING_LEG_TAIL, ORCH_WATCHDOG_KILL_GRACE_SECS='0.5',
        ) as (run, orphan):
            returncode, stderr = run.hang_up()

            assert returncode == 1, f'exit {returncode}; stderr: {stderr[-3000:]}'
            assert f'{WATCHDOG_FIRE_TRIGGER_TOKEN}={WatchdogTrigger.EOF}' in stderr, stderr[-3000:]
            assert wait_pid_gone(orphan), f'the leg orphan {orphan} outlived the fired watchdog'
            _assert_a_repo_scope_was_killed(fake_scope_systemd)
            directory = registry_dir(GitOps(run.config.git, run.config.project_root).worktree_base)
            assert reap_dead_runs(directory) == [], 'a dead record still named a live scope'


class TestCancelVerifyStopsTheKilledRunsScopes:
    @pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
    def test_cancel_stops_the_scope_its_sigkill_cannot_reach(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verify_repo: tuple[Path, str],
        fake_scope_systemd: FakeScopeSystemd,
    ) -> None:
        with _real_verify_task(
            tmp_path, verify_repo, fake_scope_systemd, 'req-cancel',
        ) as (run, orphan):
            monkeypatch.setattr(cli_config, 'load_config', lambda _: run.config)

            r = _invoke_cancel_verify(tmp_path, 'req-cancel')

            assert r.exit_code == 0, r.output
            assert wait_pid_gone(orphan, timeout=5), (
                f'the cancelled run orphan {orphan} outlived cancel-verify'
            )
            _assert_a_repo_scope_was_killed(fake_scope_systemd)
            assert _records(run.config) == []
