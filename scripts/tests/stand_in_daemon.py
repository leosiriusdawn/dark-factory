"""A stand-in for the orchestrator daemon, and fake tools to front on its PATH.

`stand_in_daemon(env)` runs a sleeping child with exactly *env* and yields its
pid, which a test hands the verify-host scripts as VERIFY_HOST_DAEMON_PID so the
production /proc environ read runs against an environment the test chose.
`fake_tool` writes an executable printing a fixed version, so a test can make
the daemon's `node` and the calling shell's `node` disagree. `reaped_pid` is a
pid whose process has exited, for the refusal when the named daemon is gone.
"""

import subprocess
import sys
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path

_SLEEPER = 'import time; print("ready", flush=True); time.sleep(600)'
REAP_TIMEOUT_SECS = 10


@contextmanager
def stand_in_daemon(env: Mapping[str, str]) -> Iterator[int]:
    """Yield the pid of a running child whose environment is exactly *env*.

    Popen returns before the kernel has set up the new image's environment, so
    /proc/<pid>/environ can read empty until the child prints its ready line.
    """
    child = subprocess.Popen([sys.executable, '-c', _SLEEPER], env=dict(env), stdout=subprocess.PIPE)
    try:
        assert child.stdout is not None
        child.stdout.readline()
        yield child.pid
    finally:
        child.terminate()
        child.communicate(timeout=REAP_TIMEOUT_SECS)


def fake_tool(directory: Path, name: str, version: str) -> Path:
    """Write an executable *name* into *directory* that prints *version*; return its path."""
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    path.write_text(f'#!/bin/sh\necho {version}\n')
    path.chmod(0o755)
    return path


def reaped_pid() -> int:
    """The pid of a child that has already exited and been reaped."""
    child = subprocess.Popen([sys.executable, '-c', 'pass'])
    child.wait(timeout=REAP_TIMEOUT_SECS)
    return child.pid
