"""Launch spawn-claude.sh with a fake ``claude`` that stays alive until the started-watchdog has returned.

While claude is held there is no exit sentinel, so the watchdog can return only
because it saw start evidence, or because it flagged the launch at its deadline.
Sleeping past that deadline proves the same thing, but costs the whole grace on
every passing run.
"""

from __future__ import annotations

import contextlib
import os
import signal
import subprocess
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from shared.testing_own_time import LINUX_HOST

HELD_CLAUDE_LIFE_SECS = 120
HELD_CLAUDE_ABANDONED_EXIT = 97
_POLL_SECS = 0.05


class WatchdogStillRunning(Exception):
    """The launcher's started-watchdog outlasted its budget."""


class ClaudeNeverStarted(Exception):
    """The launcher was still running when the budget for starting claude ran out."""


@dataclass(frozen=True)
class HeldClaude:
    """The files a held claude talks through: it creates ``started``, then exits once ``release`` exists."""

    started: Path
    release: Path


def write_held_claude(bin_dir: Path, scratch: Path, *, on_start: str = '') -> HeldClaude:
    """Write ``bin_dir/claude``, which runs the bash *on_start*, reports itself started and waits for its release.

    It never ``exec``s: the launcher's process probe looks for the claude argv.
    """
    held = HeldClaude(started=scratch / 'started', release=scratch / 'release')
    claude = bin_dir / 'claude'
    claude.write_text(
        '#!/usr/bin/env bash\n'
        f'{on_start}\n'
        f'touch "{held.started}"\n'
        f'while [ ! -e "{held.release}" ]; do\n'
        f'  [ "$SECONDS" -lt {HELD_CLAUDE_LIFE_SECS} ] || exit {HELD_CLAUDE_ABANDONED_EXIT}\n'
        '  sleep 0.1\n'
        'done\n'
        'exit 0\n'
    )
    claude.chmod(0o755)
    return held


def await_watchdog_return(launcher_pid: int, *, budget_secs: float) -> None:
    """Return once *launcher_pid* has no child running the launcher's own command line.

    A bash background subshell keeps its parent's command line; a program the
    launcher started has its own.
    """
    launcher_cmdline = _cmdline(launcher_pid)

    def returned() -> bool:
        return all(_cmdline(child) != launcher_cmdline for child in LINUX_HOST.children(launcher_pid))

    if not _poll(returned, budget_secs):
        raise WatchdogStillRunning(
            f'launcher {launcher_pid} still had a background subshell of its own after {budget_secs}s'
        )


def run_launcher_holding(
    claude: HeldClaude,
    argv: Sequence[str],
    *,
    env: Mapping[str, str],
    start_budget_secs: float,
    watchdog_budget_secs: float,
    exit_budget_secs: float,
) -> subprocess.CompletedProcess[bytes]:
    """Run the launcher *argv*, releasing *claude* only once the watchdog has returned.

    A launcher that exits before claude starts is not an error here: its result
    is returned for the caller to judge. If this raises, claude has been
    released and the launcher's process group killed.
    """
    with subprocess.Popen(
        list(argv), env=dict(env), stdout=subprocess.PIPE, stderr=subprocess.PIPE, process_group=0,
    ) as launcher:
        try:
            if not _poll(lambda: claude.started.exists() or launcher.poll() is not None, start_budget_secs):
                raise ClaudeNeverStarted(f'{argv[0]} started no claude within {start_budget_secs}s')
            await_watchdog_return(launcher.pid, budget_secs=watchdog_budget_secs)
            claude.release.touch()
            stdout, stderr = launcher.communicate(timeout=exit_budget_secs)
        except BaseException:
            claude.release.touch()
            with contextlib.suppress(ProcessLookupError):
                os.killpg(launcher.pid, signal.SIGKILL)
            raise
    return subprocess.CompletedProcess(list(argv), launcher.returncode, stdout, stderr)


def _cmdline(pid: int) -> bytes | None:
    """*pid*'s command line, or None once it has exited."""
    try:
        return Path(f'/proc/{pid}/cmdline').read_bytes() or None
    except (FileNotFoundError, ProcessLookupError):
        return None


def _poll(holds: Callable[[], bool], budget_secs: float) -> bool:
    deadline = time.monotonic() + budget_secs
    while not holds():
        if time.monotonic() >= deadline:
            return False
        time.sleep(_POLL_SECS)
    return True
