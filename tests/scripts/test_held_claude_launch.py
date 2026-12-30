"""Contract tests for ``held_claude_launch``, driven against small bash stand-in launchers.

``test_spawn_claude.py::test_a_launch_with_no_start_evidence_keeps_its_watchdog``
checks the same observation against the real launcher.
"""

from __future__ import annotations

import os
import signal
import subprocess
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest
from held_claude_launch import (
    ClaudeNeverStarted,
    HeldClaude,
    WatchdogStillRunning,
    await_watchdog_return,
    run_launcher_holding,
    write_held_claude,
)
from shared.testing_own_time import wait_on_own_time

from df_pytest_isolation import wait_pid_gone

pytestmark = pytest.mark.medium

GENEROUS_SECS = 60
SHORT_SECS = 0.5


def _write_launcher(tmp_path: Path, body: str) -> Path:
    launcher = tmp_path / 'launcher'
    launcher.write_text(f'#!/usr/bin/env bash\ncd {tmp_path}\n{body}')
    launcher.chmod(0o755)
    return launcher


@contextmanager
def _running(launcher: Path) -> Iterator[int]:
    """Start *launcher* and yield its pid once it has created its ``ready`` file."""
    proc = subprocess.Popen([str(launcher)], process_group=0)
    try:
        wait_on_own_time(proc.pid, (launcher.parent / 'ready').exists, budget=GENEROUS_SECS)
        yield proc.pid
    finally:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.wait()


def _held_launch(tmp_path: Path, launcher_body: str) -> tuple[HeldClaude, list[str], dict[str, str]]:
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    claude = write_held_claude(bin_dir, tmp_path)
    launcher = _write_launcher(tmp_path, launcher_body)
    return claude, [str(launcher)], {**os.environ, 'PATH': f'{bin_dir}:{os.environ["PATH"]}'}


def test_the_wait_ends_when_the_background_subshell_does(tmp_path: Path) -> None:
    launcher = _write_launcher(tmp_path, (
        '( while [ ! -e evidence ]; do sleep 0.05; done ) &\n'
        'touch ready\n'
        'while :; do sleep 0.1; done\n'
    ))
    with _running(launcher) as pid:
        with pytest.raises(WatchdogStillRunning):
            await_watchdog_return(pid, budget_secs=SHORT_SECS)
        (tmp_path / 'evidence').touch()
        await_watchdog_return(pid, budget_secs=GENEROUS_SECS)


def test_a_program_the_launcher_started_is_not_its_watchdog(tmp_path: Path) -> None:
    launcher = _write_launcher(tmp_path, 'sleep 600 &\necho $! > child\ntouch ready\nwait\n')
    with _running(launcher) as pid:
        await_watchdog_return(pid, budget_secs=GENEROUS_SECS)
        os.kill(int((tmp_path / 'child').read_text()), 0)


def test_an_unending_watchdog_is_reported_with_the_launchers_pid(tmp_path: Path) -> None:
    launcher = _write_launcher(tmp_path, '( while :; do sleep 0.1; done ) &\ntouch ready\nwait\n')
    with _running(launcher) as pid, pytest.raises(WatchdogStillRunning, match=str(pid)):
        await_watchdog_return(pid, budget_secs=SHORT_SECS)


def test_claude_is_held_until_the_watchdog_has_returned(tmp_path: Path) -> None:
    claude, argv, env = _held_launch(tmp_path, (
        'claude &\n'
        'claude_pid=$!\n'
        '( while [ ! -e started ]; do sleep 0.05; done\n'
        '  sleep 0.5\n'
        '  if [ -e release ]; then echo released; else echo held; fi > at_watchdog_return ) &\n'
        'wait "$claude_pid"\n'
        'echo "claude exited $?" >&2\n'
        'exit 7\n'
    ))

    result = run_launcher_holding(
        claude, argv, env=env,
        start_budget_secs=GENEROUS_SECS, watchdog_budget_secs=GENEROUS_SECS, exit_budget_secs=GENEROUS_SECS,
    )

    assert (claude.started, claude.release) == (tmp_path / 'started', tmp_path / 'release')
    assert (tmp_path / 'at_watchdog_return').read_text() == 'held\n'
    assert result.returncode == 7, result
    assert result.stderr == b'claude exited 0\n', result


def test_a_launcher_that_exits_before_claude_starts_returns_its_own_result(tmp_path: Path) -> None:
    claude, argv, env = _held_launch(tmp_path, 'echo "no terminal" >&2\nexit 126\n')

    result = run_launcher_holding(
        claude, argv, env=env,
        start_budget_secs=GENEROUS_SECS, watchdog_budget_secs=GENEROUS_SECS, exit_budget_secs=GENEROUS_SECS,
    )

    assert result.returncode == 126, result
    assert result.stderr == b'no terminal\n', result


def test_a_launcher_that_never_starts_claude_is_killed_and_releases_claude(tmp_path: Path) -> None:
    claude, argv, env = _held_launch(tmp_path, 'while :; do sleep 0.1; done\n')

    with pytest.raises(ClaudeNeverStarted) as raised:
        run_launcher_holding(
            claude, argv, env=env,
            start_budget_secs=SHORT_SECS, watchdog_budget_secs=GENEROUS_SECS, exit_budget_secs=GENEROUS_SECS,
        )

    assert wait_pid_gone(raised.value.launcher_pid, timeout=GENEROUS_SECS)
    assert claude.release.exists()


def test_a_failed_launch_reports_what_the_launcher_wrote(tmp_path: Path) -> None:
    claude, argv, env = _held_launch(tmp_path, (
        'echo "opening a window"\n'
        'echo "why it failed" >&2\n'
        '( while :; do sleep 0.1; done ) &\n'
        'claude\n'
        'wait\n'
    ))

    with pytest.raises(WatchdogStillRunning) as raised:
        run_launcher_holding(
            claude, argv, env=env,
            start_budget_secs=GENEROUS_SECS, watchdog_budget_secs=SHORT_SECS, exit_budget_secs=GENEROUS_SECS,
        )

    assert raised.value.__notes__ == [
        "the launcher's stdout:\nopening a window\n\nthe launcher's stderr:\nwhy it failed\n"
    ]


def test_a_watchdog_that_never_returns_leaves_no_launcher_and_releases_claude(tmp_path: Path) -> None:
    claude, argv, env = _held_launch(tmp_path, (
        'echo $$ > launcher.pid\n'
        '( while :; do sleep 0.1; done ) &\n'
        'claude\n'
        'wait\n'
    ))

    with pytest.raises(WatchdogStillRunning):
        run_launcher_holding(
            claude, argv, env=env,
            start_budget_secs=GENEROUS_SECS, watchdog_budget_secs=SHORT_SECS, exit_budget_secs=GENEROUS_SECS,
        )

    assert wait_pid_gone(int((tmp_path / 'launcher.pid').read_text()), timeout=GENEROUS_SECS)
    assert claude.release.exists()
