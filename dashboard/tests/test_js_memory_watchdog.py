"""The JS memory watchdog, exercised on a node process launched directly.

``js/_memory_sentinel.mjs`` bounds itself through the watchdog or by importing
``dom_harness.mjs``, then either exits or grows touched memory past its ceiling
and spins. Node runs it with no ``_node_suite`` wrapper, no data limit and no
heap cap: the shape of the 2026-12-23 orphan, which only the watchdog can stop.
"""

from __future__ import annotations

import contextlib
import fcntl
import os
import re
import signal
import subprocess
from collections.abc import Iterator
from pathlib import Path

import pytest
from _dashboard_helpers import node_path

pytestmark = [
    pytest.mark.large,
    pytest.mark.timing(
        reason='the behaviour under test is a memory bound; the literal wait deadline only turns a sentinel '
        'nothing bounded into a named failure instead of a hang'
    ),
]

SENTINEL = Path(__file__).parent / 'js' / '_memory_sentinel.mjs'
CEILING_ENV = 'DF_JS_TEST_MEMORY_CEILING_MIB'
HANG_GUARD_S = 120


def _launch_sentinel(
    bound: str, mode: str, *, ceiling_mib: int, stderr: int = subprocess.PIPE
) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(
            [node_path(), str(SENTINEL), bound, mode],
            stdout=subprocess.PIPE,
            stderr=stderr,
            text=True,
            check=False,
            env={**os.environ, CEILING_ENV: str(ceiling_mib)},
            timeout=HANG_GUARD_S,
        )
    except subprocess.TimeoutExpired as expired:
        pytest.fail(
            f'the {bound!r} sentinel outlived its {HANG_GUARD_S} s hang guard, so nothing bounded its memory\n'
            f'stdout: {_partial_capture(expired.stdout)!r}\nstderr: {_partial_capture(expired.stderr)!r}'
        )


def _partial_capture(captured: str | bytes | None) -> str:
    """A pipe's partial capture off ``TimeoutExpired``: bytes even in text mode, None for a passed fd."""
    if captured is None:
        return ''
    if isinstance(captured, bytes):
        return captured.decode(errors='replace')
    return captured


@contextlib.contextmanager
def _unwritable_stderr(state: str) -> Iterator[int]:
    """Yield a pipe write end to hand a child as fd 2, on which its writes fail.

    'reader closed' fails them with EPIPE (node ignores SIGPIPE): the orphan
    whose launching call has gone away. 'pipe full' fails them with EAGAIN,
    because node leaves fd 2 O_NONBLOCK once the watchdog's Worker starts.
    """
    if state not in ('reader closed', 'pipe full'):
        raise ValueError(f'unknown stderr state {state!r}')
    r, w = os.pipe()
    open_fds = {r, w}
    try:
        if state == 'reader closed':
            os.close(r)
            open_fds.discard(r)
        else:
            _fill_pipe(w)
        yield w
    finally:
        for fd in open_fds:
            os.close(fd)


def _fill_pipe(w: int) -> None:
    flags = fcntl.fcntl(w, fcntl.F_GETFL)
    fcntl.fcntl(w, fcntl.F_SETFL, flags | os.O_NONBLOCK)
    try:
        for chunk in (b'x' * 4096, b'x'):
            with contextlib.suppress(BlockingIOError):
                while True:
                    os.write(w, chunk)
    finally:
        fcntl.fcntl(w, fcntl.F_SETFL, flags)


def _growing_pid(stdout: str) -> int:
    match = re.search(r'^SENTINEL GROWING pid=(\d+)$', stdout, re.MULTILINE)
    assert match is not None, f'the sentinel never started growing\nstdout: {stdout!r}'
    return int(match.group(1))


def _watchdog_line(stderr: str) -> str:
    lines = [line for line in stderr.splitlines() if 'memory watchdog' in line]
    assert len(lines) == 1, f'expected one memory watchdog line\nstderr: {stderr!r}'
    return lines[0]


def _assert_killed_past_ceiling(run: subprocess.CompletedProcess[str], ceiling_mib: int) -> str:
    output = f'stdout: {run.stdout!r}\nstderr: {run.stderr!r}'
    assert run.returncode == -signal.SIGKILL, output
    pid = _growing_pid(run.stdout)
    line = _watchdog_line(run.stderr)
    for fragment in (f'pid {pid}', f'{ceiling_mib} MiB', CEILING_ENV):
        assert fragment in line, f'{fragment!r} missing from {line!r}'
    return line


@pytest.mark.defect('followup:15157:97cfdc20fac90b26')
def test_a_directly_launched_harness_process_is_killed_past_its_ceiling_naming_the_jsdom_assert_cause() -> None:
    run = _launch_sentinel('harness', 'grow', ceiling_mib=256)

    line = _assert_killed_past_ceiling(run, 256)
    assert 'node:assert' in line, line
    assert 'jsdom' in line, line


def test_the_watchdog_kills_its_process_past_the_ceiling_naming_the_callers_hint() -> None:
    run = _launch_sentinel('watchdog', 'grow', ceiling_mib=256)

    line = _assert_killed_past_ceiling(run, 256)
    assert 'sentinel hint: probe' in line, line


@pytest.mark.parametrize('bound', ['watchdog', 'harness'])
def test_a_watched_process_under_its_ceiling_exits_by_itself_with_no_watchdog_line(bound: str) -> None:
    run = _launch_sentinel(bound, 'idle', ceiling_mib=4096)

    output = f'stdout: {run.stdout!r}\nstderr: {run.stderr!r}'
    assert run.returncode == 0, output
    assert 'SENTINEL IDLE' in run.stdout, output
    assert 'memory watchdog' not in run.stderr, output


@pytest.mark.defect('review:15159:994fd6a8899f')
@pytest.mark.parametrize('stderr_state', ['reader closed', 'pipe full'])
def test_the_watchdog_still_kills_its_process_when_its_line_cannot_be_written(stderr_state: str) -> None:
    with _unwritable_stderr(stderr_state) as fd:
        run = _launch_sentinel('watchdog', 'grow', ceiling_mib=256, stderr=fd)

    assert run.returncode == -signal.SIGKILL, f'stdout: {run.stdout!r}'
    _growing_pid(run.stdout)
