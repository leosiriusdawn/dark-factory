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

import logging
import os
import re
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
from orchestrator.cli import main
from orchestrator.config import OrchestratorConfig
from orchestrator.git_ops import GitOps
from orchestrator.task_verify_spec import task_spec_to_json
from orchestrator.verify_runner import result_from_json
from orchestrator.verify_scope_registry import registry_dir

_FAKE_PGID = 55555
_REPO_SCOPE_KILL = re.compile(
    r'--user kill --signal=SIGKILL df-verify-repo-[0-9a-f]{8}-[0-9a-f]{12}\.scope'
)


def _use_scoped_host_config(monkeypatch: pytest.MonkeyPatch, repo: Path) -> OrchestratorConfig:
    config = OrchestratorConfig(
        project_root=repo, verify_cold_preprovision_command='', verify_use_cgroup_scope=True,
    )
    monkeypatch.setattr(cli_module, 'load_config', lambda _: config)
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
            recorded = calls(fake_scope_systemd)
            assert any(_REPO_SCOPE_KILL.fullmatch(c) for c in recorded), recorded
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
