"""A remote verify run stops the cgroup scopes it started, however it ends (task 7805).

A remote verify host runs no orchestrator, so nothing there sweeps leftover
``df-verify-*.scope`` units at startup. The verify CLI therefore stops every
scope it started when the run ends, and sweeps the scopes of dead runs of the
same project when it starts. A run that cannot start (its preflight, scope run
or watchdog fails to come up) still exits through the error contract and
removes its pgid file (task 13535).

The stateful fake ``systemd-run`` / ``systemctl`` (``_fake_systemd_scopes``)
models a scope as its spawn's process group, so the orphan a leg leaves behind
(reparented to the user manager, outside any /proc walk of the CLI) dies only
if the scope is really stopped.
"""

from __future__ import annotations

import contextlib
import errno
import logging
import os
import re
import shlex
import signal
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import NoReturn

import pytest
from _fake_systemd_scopes import (
    FakeScopeSystemd,
    calls,
    kill_if_alive,
    orphan_command,
    read_pidfile,
    read_ready_unit,
    sigkill_owner,
    start_scope_owner,
    wait_pid_gone,
)
from _fake_systemd_scopes import fake_scope_systemd as fake_scope_systemd
from _orch_helpers import VERIFY_CLI_PER_TEST_TIMEOUT
from _task_verify_fixtures import seed_verify_repo, task_verify_spec
from _verify_task_cli import (
    fake_dispatch_seams,
    invoke_cancel_verify,
    invoke_verify_task,
    merge_entries,
    use_host_config,
    verify_task_child_env,
    wait_for_child,
)
from click.testing import Result
from shared.proc_group import pid_running

import orchestrator.cli as cli_module
import orchestrator.cli_config as cli_config
from orchestrator.config import OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.task_verify_spec import task_spec_to_json
from orchestrator.verify_cancel import (
    WATCHDOG_FIRE_TRIGGER_TOKEN,
    WatchdogTrigger,
    collect_descendants,
    kill_process_tree,
    pgid_file,
    read_ppid_map,
)
from orchestrator.verify_runner import result_from_json
from orchestrator.verify_scope_registry import reap_dead_runs, registry_dir

pytestmark = pytest.mark.medium

_REPO_SCOPE_KILL = re.compile(
    r'--user kill --signal=SIGKILL df-verify-repo-[0-9a-f]{8}-[0-9a-f]{12}\.scope'
)


def _use_scoped_host_config(monkeypatch: pytest.MonkeyPatch, repo: Path) -> OrchestratorConfig:
    config = OrchestratorConfig(
        project_root=repo, verify_cold_preprovision_command='', verify_use_cgroup_scope=True,
    )
    monkeypatch.setattr(cli_config, 'load_config', lambda _: config)
    return config


def _invoke_verify_task(tmp_path: Path, sha: str, test_command: str, *extra: str) -> Result:
    spec_json = task_spec_to_json(task_verify_spec(sha, test_command))
    return invoke_verify_task(tmp_path, sha, spec_json, *extra)


def _assert_a_repo_scope_was_killed(fake: FakeScopeSystemd) -> None:
    recorded = calls(fake)
    assert any(_REPO_SCOPE_KILL.fullmatch(c) for c in recorded), (
        f'no repo scope was ever killed, so the leg did not run in a scope: {recorded}'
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
            fake_dispatch_seams(monkeypatch)
            extra = ('--request-id', request_id)
        pidfile = tmp_path / 'orphan.pid'
        orphan = None
        try:
            r = _invoke_verify_task(tmp_path, head_sha, orphan_command(pidfile), *extra)
            orphan = read_pidfile(pidfile)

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
            orphan = read_pidfile(pidfile)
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


class TestARunThatCannotStartLeavesNothingBehind:
    @pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
    @pytest.mark.defect('explore:20261210T052655:1')
    def test_an_unopenable_scope_record_exits_one_and_removes_the_pgid_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verify_repo: tuple[Path, str],
    ) -> None:
        repo, head_sha = verify_repo
        config = use_host_config(monkeypatch, repo)
        fake_dispatch_seams(monkeypatch)
        worktree_base = GitOps(config.git, repo).worktree_base
        worktree_base.mkdir(parents=True, exist_ok=True)
        registry = registry_dir(worktree_base)
        registry.write_text('a regular file where the run records its scopes')

        r = _invoke_verify_task(tmp_path, head_sha, 'true', '--request-id', 'req-unrecordable')

        assert r.exit_code == 1, r.output
        assert isinstance(r.exception, SystemExit), repr(r.exception)
        assert any(
            line.startswith('Error:') and str(registry) in line
            for line in r.stderr.splitlines()
        ), r.stderr
        assert not pgid_file(worktree_base, 'req-unrecordable').exists()
        assert merge_entries(worktree_base) == []

    @pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
    def test_a_watchdog_that_cannot_start_closes_the_scope_run_and_removes_the_pgid_file(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verify_repo: tuple[Path, str],
    ) -> None:
        repo, head_sha = verify_repo
        config = use_host_config(monkeypatch, repo)
        fake_dispatch_seams(monkeypatch)
        records_open_when_the_watchdog_failed: list[int] = []

        def unstartable_watchdog(*args: object, **kwargs: object) -> None:
            records_open_when_the_watchdog_failed.append(len(_records(config)))
            raise RuntimeError("can't start new thread")

        monkeypatch.setattr(cli_module, 'start_stdin_watchdog', unstartable_watchdog)

        r = _invoke_verify_task(tmp_path, head_sha, 'true', '--request-id', 'req-no-watchdog')

        assert r.exit_code == 1, r.output
        assert isinstance(r.exception, SystemExit), repr(r.exception)
        assert "Error: can't start new thread" in r.stderr, r.stderr
        worktree_base = GitOps(config.git, repo).worktree_base
        assert not pgid_file(worktree_base, 'req-no-watchdog').exists()
        assert records_open_when_the_watchdog_failed == [1]
        assert _records(config) == []


class TestARunWhoseCleanupFailsStillExitsThroughTheErrorContract:
    @pytest.mark.timeout(VERIFY_CLI_PER_TEST_TIMEOUT)
    def test_an_unremovable_pgid_file_exits_one_with_an_error_after_closing_the_scope_run(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, verify_repo: tuple[Path, str],
    ) -> None:
        repo, head_sha = verify_repo
        config = use_host_config(monkeypatch, repo)
        fake_dispatch_seams(monkeypatch)
        pgf = pgid_file(GitOps(config.git, repo).worktree_base, 'req-unremovable')
        replace_the_pgid_file_with_a_directory = (
            f'rm {shlex.quote(str(pgf))} && mkdir {shlex.quote(str(pgf))}'
        )

        r = _invoke_verify_task(
            tmp_path, head_sha, replace_the_pgid_file_with_a_directory,
            '--request-id', 'req-unremovable',
        )

        assert r.exit_code == 1, r.output
        assert isinstance(r.exception, SystemExit), repr(r.exception)
        assert any(
            line.startswith('Error:') and str(pgf) in line for line in r.stderr.splitlines()
        ), r.stderr
        assert r.stdout == '', r.stdout
        assert _records(config) == []


_CHILD_EXIT_BOUND_SECS = 60
_LEG_TAIL = 'sleep 300'
# Ignoring SIGTERM keeps the run blocked on its leg until the watchdog's
# SIGKILL, which its os._exit follows at once: the main thread's own
# scope-run close never gets to run first.
_SIGTERM_IGNORING_LEG_TAIL = "trap '' TERM; sleep 300"


def _child_env(fake: FakeScopeSystemd, **overrides: str) -> dict[str, str]:
    """The verify-task real-subprocess child env, with the fake systemd first on PATH."""
    env = verify_task_child_env()
    # conftest's autouse _isolate_orch_config pins this to false, and the env
    # outranks the child's yaml: left in place, the leg never runs in a scope.
    env.pop('ORCH_VERIFY_USE_CGROUP_SCOPE', None)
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
    """A real ``verify-task --request-id`` child whose one leg leaves an orphaned scope.

    The orphan's spawner holds it inside the child's /proc tree until
    wait_for_leg_orphan opens the spawner gate, so every run exercises the wait
    for its escape: it is handed over only once outside that tree.

    Its stderr goes to a file and its stdout to /dev/null, so no wait can block
    on a pipe the test is not reading. Only stdin, the dispatch channel, is a pipe.
    """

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
        self._spawner_gate = tmp_path / 'spawner.gate'
        os.mkfifo(self._spawner_gate)
        self._stderr_file = tmp_path / 'verify-task.stderr'
        self._fake = fake
        test_command = (
            f'{orphan_command(self.orphan_pidfile, spawner_gate=self._spawner_gate)}; '
            f'{leg_tail}'
        )
        with self._stderr_file.open('wb') as stderr:
            self.child = subprocess.Popen(
                [sys.executable, '-c', 'from orchestrator.cli import main; main()',
                 'verify-task', '--sha', head_sha,
                 '--spec', task_spec_to_json(task_verify_spec(head_sha, test_command)),
                 '--config', str(cfg_file), '--request-id', request_id],
                env=_child_env(fake, **env_overrides),
                stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=stderr,
            )

    def stderr(self) -> str:
        return self._stderr_file.read_text(errors='replace')

    def wait_exit(self) -> tuple[int, str]:
        """Wait with the dispatch channel (stdin) still open; the exit code and stderr."""
        self._wait()
        return self.hang_up()

    def hang_up(self) -> tuple[int, str]:
        """Close the dispatch channel (EOF on stdin); the exit code and stderr."""
        self._close_stdin()
        self._wait()
        return self.child.returncode, self.stderr()

    def _wait(self) -> None:
        try:
            self.child.wait(timeout=_CHILD_EXIT_BOUND_SECS)
        except subprocess.TimeoutExpired:
            pytest.fail(
                f'verify-task did not exit within {_CHILD_EXIT_BOUND_SECS}s; '
                f'stderr: {self.stderr()[-3000:]}'
            )

    def _close_stdin(self) -> None:
        if self.child.stdin is not None:
            with contextlib.suppress(OSError):
                self.child.stdin.close()

    def wait_for_leg_orphan(self) -> int:
        """The live leg orphan's pid, once it is outside the child's /proc walk, on the child's own time."""
        if not wait_for_child(self.child, self._open_spawner_gate):
            self._fail('never reached its spawner gate')
        if not wait_for_child(self.child, self._leg_orphan_escaped):
            orphan = _held_pid(self.orphan_pidfile)
            if orphan is None:
                self._fail('never started its leg orphan')
            elif not pid_running(orphan):
                self._fail(f"leg orphan {orphan} died before it left the child's /proc tree")
            else:
                self._fail(f"leg orphan {orphan} never left the child's /proc tree")
        orphan = _held_pid(self.orphan_pidfile)
        assert orphan is not None
        return orphan

    def _open_spawner_gate(self) -> bool:
        """Release the spawner if it is blocked on its gate; False while it is not there yet."""
        try:
            fd = os.open(self._spawner_gate, os.O_WRONLY | os.O_NONBLOCK)
        except OSError as exc:
            if exc.errno != errno.ENXIO:
                raise
            return False
        os.close(fd)
        return True

    def _leg_orphan_escaped(self) -> bool:
        orphan = _held_pid(self.orphan_pidfile)
        return (
            orphan is not None
            and pid_running(orphan)
            and orphan not in collect_descendants(self.child.pid, read_ppid_map())
        )

    def _fail(self, unmet: str) -> NoReturn:
        pytest.fail(
            f'verify-task (poll={self.child.poll()!r}) {unmet}; stderr: {self.stop()[-3000:]}'
        )

    def stop(self) -> str:
        """Kill the child's tree, then every scope nothing stopped, then reap; its stderr."""
        if self.child.poll() is None:
            kill_process_tree(self.child.pid, backstop_pgid=self.child.pid)
        _kill_leftover_scopes(self._fake)
        self._close_stdin()
        with contextlib.suppress(subprocess.TimeoutExpired):
            self.child.wait(timeout=_CHILD_EXIT_BOUND_SECS)
        return self.stderr()


def _held_pid(path: Path) -> int | None:
    try:
        return int(path.read_text().strip())
    except (OSError, ValueError):
        return None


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
        orphan = run.wait_for_leg_orphan()
        yield run, orphan
    finally:
        run.stop()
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

            r = invoke_cancel_verify(tmp_path, 'req-cancel')

            assert r.exit_code == 0, r.output
            assert wait_pid_gone(orphan), f'the cancelled run orphan {orphan} outlived cancel-verify'
            _assert_a_repo_scope_was_killed(fake_scope_systemd)
            assert _records(run.config) == []
