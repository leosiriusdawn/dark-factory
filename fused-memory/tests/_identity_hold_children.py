"""Real child processes for identity-hold tests: spawn, read one readiness line, reap.

Every wait on a child is bounded by its own time (shared.testing_own_time), and
readiness travels as a line on the child's stdout pipe, never as a sleep.
"""

from __future__ import annotations

import os
import select
import subprocess
import sys
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from shared.testing_own_time import exited_unreaped, wait_on_own_time

READY_LINE_BUDGET_S = 10.0
REAP_BUDGET_S = 5.0

_TREE_UNDER_TEST_SRC = Path(__file__).resolve().parents[1] / 'src'

HOLDER_BODY = '''
import sys
from fused_memory.backends.identity_holds import try_hold
hold = try_hold(sys.argv[1])
print('held' if hold is not None else 'refused', flush=True)
sys.stdin.read()
'''


def fresh_test_namespace() -> str:
    return f'fmtest-{os.getpid()}-{uuid.uuid4().hex[:8]}'


def spawn_python(body: str, *args: str, stdin: int = subprocess.PIPE) -> subprocess.Popen[str]:
    """Run *body* in a fresh interpreter that imports this tree's fused_memory."""
    env = {
        **os.environ,
        'PYTHONPATH': f'{_TREE_UNDER_TEST_SRC}{os.pathsep}' + os.environ.get('PYTHONPATH', ''),
    }
    return subprocess.Popen(
        [sys.executable, '-c', body, *args],
        stdin=stdin, stdout=subprocess.PIPE, text=True, env=env,
    )


def read_line(child: subprocess.Popen[str], *, budget: float = READY_LINE_BUDGET_S) -> str:
    """The child's next stdout line, once its pipe is readable or it has exited.

    Call it once per child before the child exits: a later line may already sit
    in the text wrapper's buffer, where select cannot see it.
    """
    stdout = child.stdout
    assert stdout is not None

    def ready() -> bool:
        readable, _, _ = select.select([stdout], [], [], 0)
        return bool(readable) or exited_unreaped(child.pid)

    wait_on_own_time(child.pid, ready, budget=budget)
    return stdout.readline()


def reap(child: subprocess.Popen[str], *, budget: float = REAP_BUDGET_S) -> int:
    """Wait, bounded on the child's own time, for a child expected to exit; reap it."""
    if child.returncode is None:
        wait_on_own_time(child.pid, lambda: exited_unreaped(child.pid), budget=budget)
    return child.wait()


def finish(child: subprocess.Popen[str], *, budget: float = REAP_BUDGET_S) -> str:
    """Close the child's stdin, kill it if still running, reap it and return its remaining stdout.

    Idempotent: a second call returns ''.
    """
    if child.stdin is not None:
        child.stdin.close()
    if child.returncode is None and not exited_unreaped(child.pid):
        child.kill()
    reap(child, budget=budget)
    assert child.stdout is not None
    if child.stdout.closed:
        return ''
    rest = child.stdout.read()
    child.stdout.close()
    return rest


@contextmanager
def holding(name: str) -> Iterator[subprocess.Popen[str]]:
    """A real child process holding *name* for the block."""
    child = spawn_python(HOLDER_BODY, name)
    try:
        line = read_line(child)
        if line != 'held\n':
            raise RuntimeError(f'holder child for {name!r} reported {line!r}, not a hold')
        yield child
    finally:
        finish(child)
