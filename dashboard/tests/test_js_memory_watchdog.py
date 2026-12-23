"""The JS memory watchdog, exercised on a node process launched directly.

``js/_memory_sentinel.mjs`` bounds itself through the watchdog or by importing
``dom_harness.mjs``, then either exits or grows touched memory past its ceiling
and spins. Node runs it with no ``_node_suite`` wrapper, no data limit and no
heap cap: the shape of the 2026-12-23 orphan, which only the watchdog can stop.
"""

from __future__ import annotations

import os
import re
import signal
import subprocess
from pathlib import Path

import pytest
from _dashboard_helpers import node_path

pytestmark = [
    pytest.mark.large,
    pytest.mark.timing(reason='a sentinel only the memory watchdog can stop is bounded by a hang guard'),
]

SENTINEL = Path(__file__).parent / 'js' / '_memory_sentinel.mjs'
CEILING_ENV = 'DF_JS_TEST_MEMORY_CEILING_MIB'
HANG_GUARD_S = 120


def _launch_sentinel(bound: str, mode: str, *, ceiling_mib: int) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(
            [node_path(), str(SENTINEL), bound, mode],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, CEILING_ENV: str(ceiling_mib)},
            timeout=HANG_GUARD_S,
        )
    except subprocess.TimeoutExpired as expired:
        pytest.fail(
            f'the {bound!r} sentinel outlived its {HANG_GUARD_S} s hang guard, so nothing bounded its memory\n'
            f'stdout: {expired.stdout!r}\nstderr: {expired.stderr!r}'
        )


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
