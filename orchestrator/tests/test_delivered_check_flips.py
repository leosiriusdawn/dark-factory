"""Which terminal owners' delivered checks one landing flips from DELIVERED to FAILED.

Driven against a real git repository: the base is a branch tip carrying the marker file, and
the head is one landing commit built on top of it.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from _delivered_check_fixtures import (
    MARKER_PATH,
    MARKER_TOKEN,
    MarkerRepo,
    install_delivered_check_script,
    script_check,
)

from orchestrator.delivered_check_flips import CheckFlip, CheckOwner, detect_check_flips

pytestmark = [pytest.mark.asyncio, pytest.mark.medium]

BRANCH = 'task/P'
ABSENT_PATTERN = 'NOT_ANYWHERE_IN_THE_TREE'


@pytest.fixture
def repo(tmp_path: Path) -> MarkerRepo:
    return MarkerRepo(tmp_path / 'repo', branch=BRANCH)


async def _real_git(argv: list[str]) -> tuple[int, str, str]:
    """A wrapper runner's real side: the subprocess, returned as (rc, stdout, stderr)."""
    proc = await asyncio.create_subprocess_exec(
        *argv, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
    )
    out, err = await proc.communicate()
    return (-1 if proc.returncode is None else proc.returncode), out.decode(), err.decode()


def _scoped_grep(name: str = 'tree-check-variant', pattern: str = MARKER_TOKEN) -> dict[str, Any]:
    return {'name': name, 'kind': 'grep', 'pattern': pattern, 'paths': [MARKER_PATH], 'expect': 'present'}


def _owner(task_id: str, *checks: dict[str, Any], dependents: tuple[str, ...] = ('20',)) -> CheckOwner:
    return CheckOwner(task_id=task_id, metadata={'delivered_checks': list(checks)}, open_dependents=dependents)


def _move(repo: MarkerRepo) -> str:
    return repo.move_on(BRANCH, MARKER_PATH, 'src/elsewhere.py')


async def _detect(
    repo: MarkerRepo, owners: list[CheckOwner], head: str, **kw: Any,
) -> tuple[CheckFlip, ...]:
    return await detect_check_flips(
        owners,
        base_sha=repo.tip_sha,
        head_sha=head,
        project_root=repo.root,
        check_timeout_secs=kw.pop('check_timeout_secs', 30.0),
        **kw,
    )


async def test_a_move_off_a_scoped_grep_check_flips_it_once_for_all_dependents(repo: MarkerRepo) -> None:
    head = _move(repo)
    owner = _owner('8810', _scoped_grep(), dependents=('20', '21', '22'))

    flips = await _detect(repo, [owner], head)

    assert len(flips) == 1
    assert flips[0].owner_id == '8810'
    assert flips[0].check_name == 'tree-check-variant'
    assert flips[0].open_dependents == ('20', '21', '22')


async def test_an_unrelated_landing_flips_nothing(repo: MarkerRepo) -> None:
    head = repo.commit_on(BRANCH, 'README.md', '# changed\n')

    assert await _detect(repo, [_owner('8810', _scoped_grep())], head) == ()


async def test_a_check_already_failing_at_base_is_no_flip(repo: MarkerRepo) -> None:
    head = _move(repo)

    flips = await _detect(repo, [_owner('8810', _scoped_grep(pattern=ABSENT_PATTERN))], head)

    assert flips == ()


async def test_a_path_check_flips_when_the_landing_removes_its_file(repo: MarkerRepo) -> None:
    head = repo.remove_on(BRANCH, MARKER_PATH)
    check = {'name': 'file', 'kind': 'path', 'paths': [MARKER_PATH], 'expect': 'present'}

    flips = await _detect(repo, [_owner('8810', check)], head)

    assert [flip.check_name for flip in flips] == ['file']


async def test_an_unscoped_grep_check_is_evaluated_and_flips(repo: MarkerRepo) -> None:
    head = repo.remove_on(BRANCH, MARKER_PATH)
    check = {'name': 'anywhere', 'kind': 'grep', 'pattern': MARKER_TOKEN, 'expect': 'present'}

    flips = await _detect(repo, [_owner('8810', check)], head)

    assert [flip.check_name for flip in flips] == ['anywhere']


async def test_an_errored_base_evaluation_is_no_flip(repo: MarkerRepo) -> None:
    base = repo.tip_sha
    head = _move(repo)

    async def base_grep_errors(argv: list[str], *args: Any, **kwargs: Any) -> tuple[int, str, str]:
        if 'grep' in argv and base in argv:
            return 2, '', 'fatal: simulated'
        return await _real_git(argv)

    assert await _detect(repo, [_owner('8810', _scoped_grep())], head, runner=base_grep_errors) == ()


async def test_a_hung_head_evaluation_is_no_flip(repo: MarkerRepo) -> None:
    head = _move(repo)

    async def head_grep_hangs(argv: list[str], *args: Any, **kwargs: Any) -> tuple[int, str, str]:
        if 'grep' in argv and head in argv:
            await asyncio.Event().wait()
        return await _real_git(argv)

    flips = await _detect(
        repo, [_owner('8810', _scoped_grep())], head, runner=head_grep_hangs, check_timeout_secs=0.2,
    )

    assert flips == ()


async def test_a_script_check_is_never_run(repo: MarkerRepo) -> None:
    ran = repo.root / 'script-ran'
    install_delivered_check_script(repo.root, 'checks/probe.sh', f'#!/bin/sh\ntouch {ran}\nexit 1\n')
    head = repo.remove_on(BRANCH, MARKER_PATH)

    flips = await _detect(repo, [_owner('8810', script_check('probe', 'checks/probe.sh'))], head)

    assert flips == ()
    assert not ran.exists()


async def test_a_scoped_check_the_landing_does_not_touch_is_never_evaluated(repo: MarkerRepo) -> None:
    head = repo.commit_on(BRANCH, 'README.md', '# changed\n')
    calls: list[list[str]] = []

    async def recording(argv: list[str], *args: Any, **kwargs: Any) -> tuple[int, str, str]:
        calls.append(list(argv))
        return await _real_git(argv)

    await _detect(repo, [_owner('8810', _scoped_grep())], head, runner=recording)

    assert calls
    assert not [argv for argv in calls if 'grep' in argv and MARKER_TOKEN in argv]


async def test_two_owners_flipped_by_one_move_give_two_sorted_flips(repo: MarkerRepo) -> None:
    head = _move(repo)
    owners = [
        _owner('9001', _scoped_grep(name='b-check')),
        _owner('8810', _scoped_grep(name='z-check'), _scoped_grep(name='a-check')),
    ]

    flips = await _detect(repo, owners, head)

    assert [(flip.owner_id, flip.check_name) for flip in flips] == [
        ('8810', 'a-check'), ('8810', 'z-check'), ('9001', 'b-check'),
    ]
