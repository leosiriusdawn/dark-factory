"""Every process this one started, directly or not: adopt them, find them, and stop them all.

A session's leader cannot answer for what it started: a tool server or a shell
job may have a session of its own and outlive it. A process that has called
``adopt_orphans`` can: the kernel gives it every descendant whose parent exits,
so it is out of descendants exactly when it is out of children, and the
kernel's own word for that is ECHILD.

Synchronous and blocking; a coroutine calls ``stop_descendants`` on a worker thread.
"""

from __future__ import annotations

import contextlib
import ctypes
import os
import signal
import time
from collections import defaultdict
from pathlib import Path
from typing import Final

from shared.pidfd import pidfd_open, pidfd_send_signal
from shared.proc_group import read_stat_fields

__all__ = ['adopt_orphans', 'live_descendants', 'stop_descendants']

_PR_SET_CHILD_SUBREAPER: Final = 36
_PROC: Final = Path('/proc')
_POLL_SECS: Final = 0.05


def adopt_orphans() -> None:
    """Become the parent of every descendant whose own parent exits, for the rest of this process's life."""
    if ctypes.CDLL(None, use_errno=True).prctl(_PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) != 0:
        error = ctypes.get_errno()
        raise OSError(error, f'prctl(PR_SET_CHILD_SUBREAPER): {os.strerror(error)}')


def live_descendants() -> tuple[int, ...]:
    """The descendants that still run. One look: what starts or is orphaned during it can be missed."""
    return tuple(pid for pid, terminated in _descendants().items() if not terminated)


def stop_descendants(*, grace_secs: float, deadline_secs: float) -> tuple[int, ...]:
    """End every descendant and return the survivors; an empty answer is proof that none is left.

    Each is asked with SIGTERM, and from *grace_secs* on killed with SIGKILL,
    until none is left or *deadline_secs* have passed. The proof needs
    ``adopt_orphans``. Call it only while nothing in this process awaits a
    child: it takes the exit status of every child there is.
    """
    started = time.monotonic()
    asked: set[int] = set()
    while not _childless():
        elapsed = time.monotonic() - started
        found = _descendants()
        if found and elapsed >= deadline_secs:
            return tuple(found)
        if elapsed >= grace_secs:
            _signal_each(found, signal.SIGKILL)
        else:
            _signal_each(found.keys() - asked, signal.SIGTERM)
            asked |= found.keys()
        time.sleep(_POLL_SECS)
    return ()


def _childless() -> bool:
    """Reap each child that has terminated; True if there is no child left in any state."""
    while True:
        try:
            pid, _status = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return True
        if pid == 0:
            return False


def _descendants() -> dict[int, bool]:
    """Each descendant's pid, and whether its main thread has terminated: the other threads may still run."""
    children: defaultdict[int, list[tuple[int, bool]]] = defaultdict(list)
    for entry in _PROC.iterdir():
        if entry.name.isdigit() and (fields := read_stat_fields(entry, skip_malformed=True)) is not None:
            children[fields.ppid].append((int(entry.name), fields.terminated))
    found: dict[int, bool] = {}
    parents = [os.getpid()]
    while parents:
        for pid, terminated in children[parents.pop()]:
            found[pid] = terminated
            parents.append(pid)
    return found


def _signal_each(pids: set[int] | dict[int, bool], sig: signal.Signals) -> None:
    for pid in pids:
        # Gone already, or not ours to signal: the next look, or the deadline, tells which.
        with contextlib.suppress(ProcessLookupError, PermissionError):
            _signal_descendant(pid, sig)


def _signal_descendant(pid: int, sig: signal.Signals) -> None:
    """Signal the process *pid* named when it was found, never one that took the number since."""
    pidfd = pidfd_open(pid)
    try:
        # The pidfd holds one process; only now does the check speak about that one.
        if _is_descendant(pid):
            pidfd_send_signal(pidfd, sig)
    finally:
        os.close(pidfd)


def _is_descendant(pid: int) -> bool:
    own = os.getpid()
    while pid > 1:
        fields = read_stat_fields(_PROC / str(pid), skip_malformed=True)
        if fields is None:
            return False
        pid = fields.ppid
        if pid == own:
            return True
    return False
