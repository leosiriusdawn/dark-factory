"""``_run_cmd`` closes a scoped leg's launch-handshake pipe on every exit arm.

Each scoped leg opens a pipe (``scope_launch_handshake.py``) inside the
long-lived orchestrator process, so one left open per leg would be a slow
leak. Real subprocesses throughout, under the exec'ing fake ``systemd-run``
and a no-op fake ``systemctl`` for the timeout and cancel teardown.

Fixtures are MODULE-LOCAL: a conftest.py edit trips verify.py's has_conftest
and widens the merge-time verify to the full owning-package suite.
"""

from __future__ import annotations

import asyncio
import os
import stat
from collections.abc import Awaitable, Callable
from pathlib import Path

import pytest
from _fake_systemd_run import fake_systemd_run as fake_systemd_run
from _fake_systemd_run import recorded_scope_spawns

from orchestrator.verify import _run_cmd

pytestmark = pytest.mark.medium


@pytest.fixture
def no_op_systemctl(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bindir = tmp_path / 'systemctl-bin'
    bindir.mkdir()
    script = bindir / 'systemctl'
    script.write_text('#!/bin/sh\nexit 0\n')
    script.chmod(script.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    monkeypatch.setenv('PATH', f'{bindir}{os.pathsep}' + os.environ['PATH'])


def _open_fd_identities() -> frozenset[tuple[str, str]]:
    """This process's open fds as (number, link target) pairs: an fd that closes simply drops out, while a new pipe or socket is seen even at a reused number, because its ``pipe:[<inode>]``/``socket:[<inode>]`` target is new.

    Not every fd kind is told apart: ``anon_inode:[eventpoll]``, ``anon_inode:[eventfd]`` and ``anon_inode:[pidfd]`` share one target per kind, and a regular file reopened at the same path keeps its target, so such an fd leaked onto a number freed in the window goes unseen.
    """
    identities = set()
    for name in os.listdir('/proc/self/fd'):
        try:
            identities.add((name, os.readlink(f'/proc/self/fd/{name}')))
        except FileNotFoundError:  # the listing's own directory fd, or one closed since
            continue
    return frozenset(identities)


# A tag of the shape shared.verify_scope_tag builds; _run_cmd refuses any other.
_SCOPE_TAG = 't7339-00007339'


async def _scoped_leg(cmd: str, cwd: Path, timeout: float = 30.0) -> tuple[int, str, bool]:
    return await _run_cmd(cmd, cwd, timeout=timeout, use_cgroup_scope=True, scope_tag=_SCOPE_TAG)


async def _exits_red(cwd: Path, argv_dir: Path) -> None:
    rc, _output, timed_out = await _scoped_leg('exit 3', cwd)
    assert (rc, timed_out) == (3, False)
    assert recorded_scope_spawns(argv_dir), 'the scope launch path was not taken'


async def _times_out(cwd: Path, argv_dir: Path) -> None:
    _rc, _output, timed_out = await _scoped_leg('sleep 30', cwd, timeout=0.5)
    assert timed_out is True
    assert recorded_scope_spawns(argv_dir), 'the scope launch path was not taken'


async def _is_cancelled(cwd: Path, argv_dir: Path) -> None:
    leg = asyncio.create_task(_scoped_leg('touch started; sleep 30', cwd))
    while not (cwd / 'started').exists() and not leg.done():
        await asyncio.sleep(0.02)
    leg.cancel()
    with pytest.raises(asyncio.CancelledError):
        await leg
    assert recorded_scope_spawns(argv_dir), 'the scope launch path was not taken'


async def _spawn_fails(cwd: Path, argv_dir: Path) -> None:
    rc, output, _timed_out = await _scoped_leg('true', cwd / 'missing')
    assert rc == 1
    assert output.startswith('Command failed: '), output


@pytest.mark.asyncio
@pytest.mark.timeout(30)
@pytest.mark.usefixtures('no_op_systemctl')
@pytest.mark.parametrize(
    'arm',
    [_exits_red, _times_out, _is_cancelled, _spawn_fails],
    ids=['exits-red', 'times-out', 'is-cancelled', 'spawn-fails'],
)
async def test_scoped_leg_leaves_no_fd_open(
    arm: Callable[[Path, Path], Awaitable[None]], tmp_path: Path, fake_systemd_run: Path,
):
    before = _open_fd_identities()
    await arm(tmp_path, fake_systemd_run)
    assert _open_fd_identities() - before == frozenset()


def test_an_fd_closed_inside_the_window_is_not_reported():
    r, w = os.pipe()
    before = _open_fd_identities()
    # What a GC pass collecting an earlier test's leaked event loop does mid-window.
    os.close(r)
    os.close(w)
    assert _open_fd_identities() - before == frozenset()


def test_a_pipe_reopened_at_a_closed_fd_number_is_reported():
    a_r, a_w = os.pipe()
    b_r = b_w = -1
    try:
        before = _open_fd_identities()
        b_r, b_w = os.pipe()
        os.dup2(b_r, a_r)  # closes A's read end and puts B's read end at A's number
        assert (str(a_r), f'pipe:[{os.fstat(b_r).st_ino}]') in _open_fd_identities() - before
    finally:
        for fd in (a_r, a_w, b_r, b_w):
            if fd >= 0:
                os.close(fd)
