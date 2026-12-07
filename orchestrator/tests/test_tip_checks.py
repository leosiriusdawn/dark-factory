"""A sealed dependency's delivered checks read at its branch tip (start on queued work, PRD 5.4).

Driven against a real repository: ``main`` plus ``task/P``, whose tip adds a marker file.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from _delivered_check_fixtures import (
    MARKER_PATH,
    MARKER_TOKEN,
    MarkerRepo,
    grep_check,
    install_delivered_check_script,
    script_check,
)
from shared.git_async import run_git

from orchestrator.delivered_checks import ChecksAtCommit
from orchestrator.tip_checks import TipChecks

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


class _CountingRunner:
    """A real git runner, counting every call and every grep it is asked to run."""

    def __init__(self, *, fail_first_greps: int = 0) -> None:
        self.calls = 0
        self.greps = 0
        self._fail_first_greps = fail_first_greps

    async def __call__(self, argv, *args, **kwargs) -> tuple[int, str, str]:
        self.calls += 1
        if 'grep' in argv:
            self.greps += 1
            if self.greps <= self._fail_first_greps:
                return (128, '', 'fatal: transient')
        result = await run_git(argv, *args, bounded=False, **kwargs)
        return result.returncode, result.stdout, result.stderr


@pytest.fixture
def repo(tmp_path: Path) -> MarkerRepo:
    return MarkerRepo(tmp_path / 'repo', 'task/P')


def _tip_checks(repo: MarkerRepo, runner: _CountingRunner) -> TipChecks:
    return TipChecks(repo.root, 'task/', runner=runner)


def _checking(*checks: dict) -> dict:
    return {'delivered_checks': list(checks)}


@pytest.mark.parametrize('metadata', [None, {}, {'delivered_checks': []}])
async def test_no_declared_checks_pass_with_no_git(repo: MarkerRepo, metadata: dict | None) -> None:
    runner = _CountingRunner()

    assert await _tip_checks(repo, runner).verdict('P', metadata, check_timeout_secs=30.0) is ChecksAtCommit.PASSED
    assert runner.calls == 0


async def test_a_check_present_at_the_tip_passes(repo: MarkerRepo) -> None:
    verdict = await _tip_checks(repo, _CountingRunner()).verdict('P', _checking(grep_check(MARKER_TOKEN)), check_timeout_secs=30.0)

    assert verdict is ChecksAtCommit.PASSED


async def test_a_pattern_absent_at_the_tip_fails(repo: MarkerRepo) -> None:
    verdict = await _tip_checks(repo, _CountingRunner()).verdict('P', _checking(grep_check('NOT_IN_THE_TREE')), check_timeout_secs=30.0)

    assert verdict is ChecksAtCommit.FAILED


async def test_a_script_check_is_never_run(repo: MarkerRepo) -> None:
    ran = repo.root / 'script-ran'
    install_delivered_check_script(repo.root, 'checks/probe.sh', f'#!/bin/sh\ntouch {ran}\n')
    metadata = _checking(grep_check(MARKER_TOKEN), script_check('probe', 'checks/probe.sh'))

    assert await _tip_checks(repo, _CountingRunner()).verdict('P', metadata, check_timeout_secs=30.0) is ChecksAtCommit.SCRIPT_KIND
    assert not ran.exists()


async def test_a_task_with_no_branch_is_errored(repo: MarkerRepo) -> None:
    verdict = await _tip_checks(repo, _CountingRunner()).verdict('Q', _checking(grep_check(MARKER_TOKEN)), check_timeout_secs=30.0)

    assert verdict is ChecksAtCommit.ERRORED


class TestKeptByTaskTipAndDescriptor:
    async def test_a_second_read_at_the_same_tip_runs_no_check(self, repo: MarkerRepo) -> None:
        runner = _CountingRunner()
        tip_checks = _tip_checks(repo, runner)
        metadata = _checking(grep_check(MARKER_TOKEN))

        assert await tip_checks.verdict('P', metadata, check_timeout_secs=30.0) is ChecksAtCommit.PASSED
        assert await tip_checks.verdict('P', metadata, check_timeout_secs=30.0) is ChecksAtCommit.PASSED
        assert runner.greps == 1

    async def test_a_kept_failure_is_served_again(self, repo: MarkerRepo) -> None:
        runner = _CountingRunner()
        tip_checks = _tip_checks(repo, runner)
        metadata = _checking(grep_check('NOT_IN_THE_TREE'))

        assert await tip_checks.verdict('P', metadata, check_timeout_secs=30.0) is ChecksAtCommit.FAILED
        assert await tip_checks.verdict('P', metadata, check_timeout_secs=30.0) is ChecksAtCommit.FAILED
        assert runner.greps == 1

    async def test_a_new_commit_on_the_branch_runs_the_check_again(self, repo: MarkerRepo) -> None:
        runner = _CountingRunner()
        tip_checks = _tip_checks(repo, runner)
        metadata = _checking(grep_check('ADDED_LATER'))
        assert await tip_checks.verdict('P', metadata, check_timeout_secs=30.0) is ChecksAtCommit.FAILED

        repo.commit_on('task/P', MARKER_PATH, 'ADDED_LATER\n')

        assert await tip_checks.verdict('P', metadata, check_timeout_secs=30.0) is ChecksAtCommit.PASSED
        assert runner.greps == 2

    async def test_an_edited_descriptor_runs_again_at_the_same_tip(self, repo: MarkerRepo) -> None:
        runner = _CountingRunner()
        tip_checks = _tip_checks(repo, runner)
        assert await tip_checks.verdict('P', _checking(grep_check('NOT_IN_THE_TREE')), check_timeout_secs=30.0) is ChecksAtCommit.FAILED

        assert await tip_checks.verdict('P', _checking(grep_check(MARKER_TOKEN)), check_timeout_secs=30.0) is ChecksAtCommit.PASSED
        assert runner.greps == 2

    async def test_an_errored_verdict_is_not_kept(self, repo: MarkerRepo) -> None:
        runner = _CountingRunner(fail_first_greps=1)
        tip_checks = _tip_checks(repo, runner)
        metadata = _checking(grep_check(MARKER_TOKEN))

        assert await tip_checks.verdict('P', metadata, check_timeout_secs=30.0) is ChecksAtCommit.ERRORED
        assert await tip_checks.verdict('P', metadata, check_timeout_secs=30.0) is ChecksAtCommit.PASSED
        assert runner.greps == 2
