"""A stand-in for the orchestrator daemon, and fake tools to front on its PATH.

`stand_in_daemon(env)` runs a child with exactly *env*, alive until the context
exits, and yields its pid, which a test hands the verify-host scripts as VERIFY_HOST_DAEMON_PID so the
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

_READY = 'ready\n'
_WAIT_FOR_STDIN_CLOSE = f'import sys; print({_READY.strip()!r}, flush=True); sys.stdin.read()'
REAP_TIMEOUT_SECS = 10


@contextmanager
def stand_in_daemon(env: Mapping[str, str]) -> Iterator[int]:
    """Yield the pid of a child whose environment is exactly *env*, running until the context exits.

    Popen returns before the kernel has set up the new image's environment, so
    /proc/<pid>/environ can read empty until the child prints its ready line.
    The child blocks reading its stdin, so it lives exactly as long as the
    context: closing that pipe on exit is what ends it.
    """
    child = subprocess.Popen(
        [sys.executable, '-c', _WAIT_FOR_STDIN_CLOSE], env=dict(env),
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )
    try:
        assert child.stdout is not None
        ready = child.stdout.readline()
        assert ready == _READY, f'stand-in daemon {child.pid} exited before it was ready (printed {ready!r})'
        yield child.pid
    finally:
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
