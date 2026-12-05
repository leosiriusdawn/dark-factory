"""A predecessor's delivered checks evaluated at one commit (early-start PRD §5.1, choice 1).

Driven against a real git repository: ``main`` plus a branch whose tip adds a marker file.
"""

from __future__ import annotations

import asyncio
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

from orchestrator.delivered_checks import ChecksAtCommit, evaluate_delivered_checks_at

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]


@pytest.fixture
def repo(tmp_path: Path) -> MarkerRepo:
    return MarkerRepo(tmp_path / 'repo')


def _path(path: str) -> dict:
    return {'name': 'file', 'kind': 'path', 'paths': [path], 'expect': 'present'}


async def _evaluate(repo: MarkerRepo, metadata: dict | None, *, commit: str | None = None, **kw):
    return await evaluate_delivered_checks_at(
        metadata,
        commit=commit or repo.tip_sha,
        project_root=repo.root,
        check_timeout_secs=kw.pop('check_timeout_secs', 30.0),
        **kw,
    )


@pytest.mark.parametrize('metadata', [None, {}, {'delivered_checks': []}])
async def test_no_declared_checks_passes(repo: MarkerRepo, metadata: dict | None) -> None:
    assert await _evaluate(repo, metadata) is ChecksAtCommit.PASSED


async def test_a_grep_check_is_read_at_the_given_commit(repo: MarkerRepo) -> None:
    metadata = {'delivered_checks': [grep_check(MARKER_TOKEN)]}

    assert await _evaluate(repo, metadata) is ChecksAtCommit.PASSED
    assert await _evaluate(repo, metadata, commit=repo.main_sha) is not ChecksAtCommit.PASSED


async def test_a_grep_check_that_does_not_match_at_the_tip_fails(repo: MarkerRepo) -> None:
    metadata = {'delivered_checks': [grep_check('NOT_ANYWHERE_IN_THE_TREE')]}

    assert await _evaluate(repo, metadata) is ChecksAtCommit.FAILED


async def test_a_path_check_present_at_the_tip_passes(repo: MarkerRepo) -> None:
    metadata = {'delivered_checks': [_path(MARKER_PATH)]}

    assert await _evaluate(repo, metadata) is ChecksAtCommit.PASSED


async def test_a_script_check_is_never_run(repo: MarkerRepo) -> None:
    ran = repo.root / 'script-ran'
    install_delivered_check_script(repo.root, 'checks/probe.sh', f'#!/bin/sh\ntouch {ran}\n')
    metadata = {
        'delivered_checks': [grep_check(MARKER_TOKEN), script_check('probe', 'checks/probe.sh'), _path(MARKER_PATH)],
    }

    assert await _evaluate(repo, metadata) is ChecksAtCommit.SCRIPT_KIND
    assert not ran.exists()


async def test_an_unreadable_entry_fails(repo: MarkerRepo) -> None:
    metadata = {'delivered_checks': [grep_check(MARKER_TOKEN), 'not-a-descriptor']}

    assert await _evaluate(repo, metadata) is ChecksAtCommit.FAILED


async def test_a_commit_git_cannot_resolve_is_errored(repo: MarkerRepo) -> None:
    metadata = {'delivered_checks': [grep_check(MARKER_TOKEN)]}

    assert await _evaluate(repo, metadata, commit='f' * 40) is ChecksAtCommit.ERRORED


async def test_a_failed_check_outranks_an_errored_one(repo: MarkerRepo) -> None:
    metadata = {'delivered_checks': [grep_check('NOT_ANYWHERE_IN_THE_TREE'), _path(MARKER_PATH)]}

    async def _runner(argv, **kwargs) -> tuple[int, str, str]:
        if 'grep' in argv:
            return (1, '', '')
        return (128, '', 'fatal: transient')

    assert await _evaluate(repo, metadata, runner=_runner) is ChecksAtCommit.FAILED


@pytest.mark.timing(reason='check_timeout_secs bounds a hung delivered check; a timeout must read as ERRORED, never PASSED')
async def test_a_check_that_outruns_its_timeout_is_errored(repo: MarkerRepo) -> None:
    async def _hung_runner(argv, **_kwargs) -> tuple[int, str, str]:
        await asyncio.Event().wait()
        return (0, '', '')

    metadata = {'delivered_checks': [grep_check(MARKER_TOKEN)]}

    verdict = await _evaluate(repo, metadata, check_timeout_secs=0.05, runner=_hung_runner)

    assert verdict is ChecksAtCommit.ERRORED
