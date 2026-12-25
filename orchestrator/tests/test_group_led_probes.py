"""Contract tests for ``group_led_probes``, the concurrent probe runner.

Every test drives real processes and patches nothing.
"""

from __future__ import annotations

import contextlib
import os
import signal
import subprocess
import sys
import textwrap
import threading
from pathlib import Path

import pytest
from _group_led_probes import ProbeCommand, group_led_probes
from df_pytest_isolation import wait_pid_gone
from shared.pidfd import pidfd_open, pidfd_send_signal

pytestmark = pytest.mark.medium

_DEADLOCK_BREAKER_SECS = 30

#: Execs into a ``sleep`` holding the probe's pipes, after starting a second
#: ``sleep``, in a process group of its own, that inherits them too.
_OUT_OF_GROUP_STRAGGLER = textwrap.dedent('''
    import os, subprocess
    straggler = subprocess.Popen(['sleep', '600'], process_group=0)
    print(straggler.pid, flush=True)
    os.execvp('sleep', ['sleep', '600'])
''')


class _BlockFailed(Exception):
    """Stands in for the failure that ends a probe block early, such as a pytest-timeout."""


def _first_line_pid(probe: subprocess.Popen[str]) -> int:
    assert probe.stdout is not None
    return int(probe.stdout.readline())


@pytest.mark.defect('review:12804:31861d41cde8')
def test_an_exception_in_the_block_leaves_no_member_of_a_probes_group_running(tmp_path: Path) -> None:
    # The leader execs into the pipe-holder; the backgrounded sleep stays in its
    # group but holds none of the pipes, so nothing about the output keeps it alive.
    command = ProbeCommand(
        ('sh', '-c', 'sleep 600 </dev/null >/dev/null 2>&1 & echo $!; exec sleep 600'), tmp_path,
    )
    descendants: list[int] = []
    with pytest.raises(_BlockFailed), group_led_probes({'probe': command}, env=os.environ) as probes:
        descendants.append(_first_line_pid(probes['probe']))
        raise _BlockFailed

    [descendant] = descendants
    assert wait_pid_gone(descendant, timeout=_DEADLOCK_BREAKER_SECS), (
        f'the backgrounded sleep {descendant} is still running: the probe\'s '
        'process group must be killed when the block exits.'
    )


@pytest.mark.defect('review:12804:31861d41cde8')
def test_an_exception_in_the_block_does_not_wait_for_a_descendant_that_left_the_group(tmp_path: Path) -> None:
    command = ProbeCommand((sys.executable, '-c', _OUT_OF_GROUP_STRAGGLER), tmp_path)
    released_by_guard = threading.Event()
    straggler_pidfds: list[int] = []

    def kill_the_straggler() -> None:
        for pidfd in straggler_pidfds:
            with contextlib.suppress(ProcessLookupError):
                pidfd_send_signal(pidfd, signal.SIGKILL)

    def guard() -> None:
        released_by_guard.set()
        kill_the_straggler()

    deadlock_breaker = threading.Timer(_DEADLOCK_BREAKER_SECS, guard)
    try:
        with pytest.raises(_BlockFailed), group_led_probes({'probe': command}, env=os.environ) as probes:
            straggler_pidfds.append(pidfd_open(_first_line_pid(probes['probe'])))
            deadlock_breaker.start()
            raise _BlockFailed

        assert not released_by_guard.is_set(), (
            'the block\'s exit waited on a descendant outside the probe\'s process group '
            'until the deadlock breaker killed it: the cleanup must not read the output pipes.'
        )
    finally:
        deadlock_breaker.cancel()
        if deadlock_breaker.ident is not None:
            deadlock_breaker.join()
        kill_the_straggler()
        for pidfd in straggler_pidfds:
            os.close(pidfd)


def test_a_leader_the_block_reaped_still_has_its_group_killed_on_exit(tmp_path: Path) -> None:
    command = ProbeCommand(('sh', '-c', 'sleep 600 </dev/null >/dev/null 2>&1 & echo $!'), tmp_path)
    descendants: list[int] = []
    with group_led_probes({'probe': command}, env=os.environ) as probes:
        descendants.append(_first_line_pid(probes['probe']))
        assert probes['probe'].wait() == 0

    [descendant] = descendants
    assert wait_pid_gone(descendant, timeout=_DEADLOCK_BREAKER_SECS), (
        f'the backgrounded sleep {descendant} outlived the block: reaping the '
        'leader inside the block must not spare the rest of its process group.'
    )


def test_a_probe_read_to_completion_keeps_its_exit_status_and_both_streams(tmp_path: Path) -> None:
    command = ProbeCommand(
        (sys.executable, '-c', 'import sys; print("to-out"); print("to-err", file=sys.stderr); sys.exit(3)'),
        tmp_path,
    )
    with group_led_probes({'probe': command}, env=os.environ) as probes:
        stdout, stderr = probes['probe'].communicate()

    assert probes['probe'].returncode == 3, (stdout, stderr)
    assert stdout == 'to-out\n', stderr
    assert stderr == 'to-err\n', stdout
