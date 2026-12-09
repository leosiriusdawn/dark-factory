"""Verify's command spawn under file-descriptor pressure (task 6329).

On 2026-10-04 an orchestrator at its 1024 open-file soft limit failed every
leg of a verify, ``true`` included, in about a millisecond: the spawn raised
EMFILE before any process existed, and the leg read UNKNOWN_TEST_FAILURE. A
spawn refused for want of fds never started the command, so it is the same
structural fact as a refused scope launch: ``LaunchRefused``, ENV_TRANSIENT.

A real EMFILE is induced only in a CHILD interpreter: lowering the pytest
worker's own limit would starve every later test on the worker.

Fixtures are MODULE-LOCAL: a conftest.py edit trips verify.py's has_conftest
and widens the merge-time verify to the full owning-package suite.
"""

from __future__ import annotations

import asyncio
import errno
import json
import os
import sys
from pathlib import Path

import pytest
from _fake_systemd_run import fake_systemd_run as fake_systemd_run
from shared.testing_own_time import run_on_own_time

from orchestrator.config import ModuleConfig, OrchestratorConfig
from orchestrator.verify import _run_cmd, run_verification
from orchestrator.verify_categories import FailureCategory

pytestmark = pytest.mark.medium

# A tag of the shape shared.verify_scope_tag builds; _run_cmd refuses any other.
_SCOPE_TAG = 't6329-00006329'
_CHILD_OWN_TIME_BUDGET_SECS = 60.0


@pytest.fixture(params=[pytest.param(False, id='unscoped'), pytest.param(True, id='scoped')])
def spawn_kwargs(request: pytest.FixtureRequest) -> dict[str, object]:
    """_run_cmd's spawn path: plain, or in a scope the recording fake systemd-run launches."""
    if not request.param:
        return {'use_cgroup_scope': False}
    request.getfixturevalue('fake_systemd_run')
    return {'use_cgroup_scope': True, 'scope_tag': _SCOPE_TAG}


def _open_fds() -> list[str]:
    return sorted(os.listdir('/proc/self/fd'))


_CHILD = """
import asyncio, json, os, resource, sys
from pathlib import Path

from orchestrator.verify import LaunchRefused, _run_cmd

cwd = Path(sys.argv[1])
spawn_kwargs = json.loads(sys.argv[2])


def open_fds():
    return sorted(os.listdir('/proc/self/fd'))


async def main():
    await _run_cmd('true', cwd, timeout=30, **spawn_kwargs)
    fds_before = open_fds()
    lowest_free_fd = os.open(os.devnull, os.O_RDONLY)
    os.close(lowest_free_fd)
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    resource.setrlimit(resource.RLIMIT_NOFILE, (lowest_free_fd, hard))
    try:
        outcome = await _run_cmd('true', cwd, timeout=30, **spawn_kwargs)
    finally:
        resource.setrlimit(resource.RLIMIT_NOFILE, (soft, hard))
    rc, output, timed_out = outcome
    print(json.dumps({
        'launch_refused': isinstance(outcome, LaunchRefused),
        'rc': rc, 'output': output, 'timed_out': timed_out,
        'fds_before': fds_before, 'fds_after': open_fds(),
    }))


asyncio.run(main())
"""


def _spawn_at_the_fd_limit(cwd: Path, spawn_kwargs: dict[str, object]) -> dict:
    child = run_on_own_time(
        [sys.executable, '-c', _CHILD, str(cwd), json.dumps(spawn_kwargs)],
        budget=_CHILD_OWN_TIME_BUDGET_SECS,
    )
    assert child.returncode == 0, child.stderr
    return json.loads(child.stdout)


class TestSpawnRefusedForWantOfFds:

    def test_is_a_launch_refusal_that_leaves_no_fd_open(self, tmp_path, spawn_kwargs):
        report = _spawn_at_the_fd_limit(tmp_path, spawn_kwargs)

        assert report['launch_refused'] is True, report
        assert (report['rc'], report['timed_out']) == (1, False), report
        assert 'Too many open files' in report['output'], report
        assert report['fds_after'] == report['fds_before']


@pytest.fixture
def emfile_at_every_shell_spawn(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _refuse(*_args, **_kwargs):
        raise OSError(errno.EMFILE, 'Too many open files')

    monkeypatch.setattr(asyncio, 'create_subprocess_shell', _refuse)


@pytest.mark.usefixtures('code_default_config', 'emfile_at_every_shell_spawn')
class TestVerificationOfARefusedSpawnIsEnvTransient:

    @pytest.mark.asyncio
    async def test_every_leg_refused_for_want_of_fds_is_env_transient(self, tmp_path):
        worktree = tmp_path / 'wt'
        worktree.mkdir()

        result = await run_verification(
            worktree,
            OrchestratorConfig(verify_use_cgroup_scope=False),
            module_config=ModuleConfig(
                prefix='pkg', test_command='true', lint_command='true', type_check_command='true',
            ),
            max_retries=0,
            role='task',
        )

        assert result.passed is False
        assert result.category == FailureCategory.ENV_TRANSIENT, result.summary


_BURST_LEGS: list[tuple[str, float, tuple[int, bool]]] = [
    (cmd, 30.0, expected)
    for _ in range(5)
    for cmd, expected in [('true', (0, False)), ('exit 3', (3, False)), ('echo out', (0, False))]
]
_TIMEOUT_LEG = ('sleep 30', 0.5, (1, True))


@pytest.fixture
def burst_legs(spawn_kwargs: dict[str, object]) -> list[tuple[str, float, tuple[int, bool]]]:
    """A scoped timeout's teardown needs a fake systemctl, so only the unscoped burst
    times a leg out; test_verify_scope_handshake_fds.py pins the scoped timeout arm."""
    return _BURST_LEGS if spawn_kwargs['use_cgroup_scope'] else [*_BURST_LEGS, _TIMEOUT_LEG]


class TestBurstLeavesNoFdOpen:

    @pytest.mark.asyncio
    @pytest.mark.timeout(30)
    async def test_concurrent_streamed_legs_return_the_fd_table_to_baseline(
        self, tmp_path, spawn_kwargs, burst_legs,
    ):
        before = _open_fds()

        outcomes = await asyncio.gather(*(
            _run_cmd(cmd, tmp_path, timeout=timeout, log_path=tmp_path / f'leg-{i}.log', **spawn_kwargs)
            for i, (cmd, timeout, _expected) in enumerate(burst_legs)
        ))

        assert [(rc, timed_out) for rc, _output, timed_out in outcomes] == [
            expected for _cmd, _timeout, expected in burst_legs
        ]
        assert _open_fds() == before
