"""Stalls the first matching filesystem audit event in the thread that raised it, so a
test can see which thread did the work and act while it is held (task 10876).

One process-wide ``sys.addaudithook`` serves every stall; an audit hook cannot be
removed, so it does nothing while no stall is armed, and it never raises into the
audited call. A stall the event loop's own thread reaches is not held, because
holding it would freeze the test: it is recorded as ``blocked_loop`` instead.
"""

from __future__ import annotations

import contextlib
import sys
import threading
from collections.abc import Iterator
from typing import Any


class AuditStall:
    """One armed stall, as the test sees it: whether it was reached, on which thread, and its release."""

    def __init__(self, event: str, path_fragment: str, loop_thread: int) -> None:
        self.event = event
        self.path_fragment = path_fragment
        self.loop_thread = loop_thread
        self.stalled = threading.Event()
        self.blocked_loop = False
        self.raised_on: int | None = None
        self._release = threading.Event()

    def reached(self) -> bool:
        return self.stalled.is_set() or self.blocked_loop

    def release(self) -> None:
        self._release.set()

    def matches(self, event: str, args: tuple[Any, ...]) -> bool:
        return event == self.event and bool(args) and self.path_fragment in str(args[0])

    def hold_in_this_thread(self) -> None:
        self.raised_on = threading.get_ident()
        if self.raised_on == self.loop_thread:
            self.blocked_loop = True
            return
        self.stalled.set()
        self._release.wait()


_lock = threading.Lock()
_armed: AuditStall | None = None
_installed = False


def _claim(event: str, args: tuple[Any, ...]) -> AuditStall | None:
    global _armed
    with _lock:
        stall = _armed
        if stall is None or not stall.matches(event, args):
            return None
        _armed = None
        return stall


def _hook(event: str, args: tuple[Any, ...]) -> None:
    if _armed is None:
        return
    try:
        stall = _claim(event, args)
        if stall is not None:
            stall.hold_in_this_thread()
    except Exception:
        return


def _install() -> None:
    global _installed
    with _lock:
        if not _installed:
            sys.addaudithook(_hook)
            _installed = True


@contextlib.contextmanager
def stalling_first_audit_event(
    event: str, *, path_fragment: str, loop_thread: int,
) -> Iterator[AuditStall]:
    """Hold the first *event* whose path names *path_fragment*, raised after entry, until released.

    Leaving the block releases it, and disarms it if it was never reached.
    """
    global _armed
    _install()
    stall = AuditStall(event, path_fragment, loop_thread)
    with _lock:
        if _armed is not None:
            raise RuntimeError(f'an audit stall on {_armed.event!r} is already armed')
        _armed = stall
    try:
        yield stall
    finally:
        with _lock:
            if _armed is stall:
                _armed = None
        stall.release()
