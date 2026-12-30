"""Shared test kit: a fake CLI child for ``run_cli_subprocess``'s watchdog kill path, and a parser for the kill line it renders.

One copy for every suite that drives a watchdog kill, so a change to the
fake-proc contract or to ``shared/src/shared/watchdog_bounds.py::render_kill_stderr``'s
wording is made once. Consumers import by bare module name
(``from _watchdog_fakes import ...``): ``conftest.py`` prepends ``shared/tests``
to ``sys.path``. The leading underscore keeps pytest from collecting it.
"""

from __future__ import annotations

import asyncio
import re
from unittest.mock import AsyncMock, MagicMock

__all__ = ['ELAPSED_ROUNDING_SECS', 'make_watchdog_proc', 'parse_kill_stderr']

# render_kill_stderr prints elapsed (and idle) to one decimal place, so a
# figure read back from stderr can sit up to this far below the true value.
ELAPSED_ROUNDING_SECS = 0.05

_KILL_STDERR_RE = re.compile(
    r'after (\d+\.\d)s: (\w+) timeout \(bound=([^),]+)(?:, idle=(\d+\.\d)s)?\)'
)


def make_watchdog_proc(*, flush: tuple[bytes, bytes] | None = None) -> MagicMock:
    """A fake CLI proc that drives ``run_cli_subprocess``'s watchdog kill path.

    communicate() hangs on its first call until the watchdog cancels it. Its
    second call, inside the SIGTERM grace, raises TimeoutError when *flush* is
    None (the SIGKILL branch, so ``terminate_process_group`` is called) and
    returns *flush* otherwise (the SIGTERM-flush branch).
    """
    calls = 0

    async def communicate(input=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            await asyncio.Event().wait()
        if flush is None:
            raise TimeoutError
        return flush

    proc = MagicMock()
    proc.communicate = communicate
    proc.terminate = MagicMock()
    proc.kill = MagicMock()
    proc.wait = AsyncMock()
    proc.returncode = None
    proc.pid = 12345
    return proc


def parse_kill_stderr(stderr: str) -> tuple[float, str, str, float | None]:
    """The (elapsed, regime, bound, idle) a ``render_kill_stderr`` line names.

    *bound* is the raw figure, e.g. ``'0.2s'`` or ``'unset'``; *idle* is None
    for every regime but ``working_idle``.
    """
    match = _KILL_STDERR_RE.search(stderr)
    assert match is not None, f'stderr names no attributed watchdog kill: {stderr!r}'
    idle = None if match.group(4) is None else float(match.group(4))
    return float(match.group(1)), match.group(2), match.group(3), idle
