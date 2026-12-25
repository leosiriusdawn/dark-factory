"""Live processes whose command line has a remote verify dispatch's shape, for pgrep-driven tests.

A sleeper is returned only once its own code has run and said so on stdout.
Popen returns when exec closes the child's CLOEXEC pipe, before the kernel
publishes the new argv, so a pgrep -f in that window reads the child as
absent. The same handshake: shared/tests/test_proc_group.py::test_snapshot_includes_cmdline.
"""

import subprocess
import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager

_READY_THEN_SLEEP = 'import sys, time; sys.stdout.write("ready\\n"); sys.stdout.flush(); time.sleep(60)'


def sleeper(*argv: str) -> subprocess.Popen:
    child = subprocess.Popen(
        [sys.executable, '-S', '-c', _READY_THEN_SLEEP, *argv], stdout=subprocess.PIPE,
    )
    assert child.stdout is not None
    line = child.stdout.readline()
    if line != b'ready\n':
        stop(child)
        raise AssertionError(
            f'sleeper {argv!r} (pid {child.pid}) exited {child.returncode} '
            f'before its code ran; read {line!r}'
        )
    return child


def verify_sleeper(subcommand: str, request_id: str) -> subprocess.Popen:
    """A process whose command line has a dispatch's shape, its spec past 4096 bytes."""
    return sleeper(
        'orchestrator', subcommand, '--sha', 's', '--request-id', request_id,
        '--spec', 'x' * 9000,
    )


def stop(*children: subprocess.Popen) -> None:
    for child in children:
        child.kill()
        child.wait()
        if child.stdout is not None:
            child.stdout.close()


@contextmanager
def stopped_on_exit() -> Iterator[Callable[[subprocess.Popen], subprocess.Popen]]:
    """Yield ``adopt``, which returns its child unchanged; on exit stop every adopted child."""
    children: list[subprocess.Popen] = []

    def adopt(child: subprocess.Popen) -> subprocess.Popen:
        children.append(child)
        return child

    try:
        yield adopt
    finally:
        stop(*children)
