"""Aborts, before the kernel sees it, any bind of a production identity hold made by the test process.

One process-wide ``sys.addaudithook`` serves every guard; an audit hook cannot be
removed, so it does nothing while no guard is armed and ignores every event but
``socket.bind``. A guarded production bind closes the binding socket, raises
ProductionIdentityHoldBound into the binding call and is recorded on the innermost armed guard only, so the
record survives code under test that swallows the exception.
"""

from __future__ import annotations

import contextlib
import socket
import sys
import threading
from collections.abc import Iterator
from typing import Any

from fused_memory.backends.identity_holds import PRODUCTION_NAMESPACE

_PRODUCTION_PREFIX = f'\0{PRODUCTION_NAMESPACE}:'


class ProductionIdentityHoldBound(RuntimeError):
    """A test tried to bind a production identity hold; the bind never happened."""

    def __init__(self, address: str) -> None:
        super().__init__(f'test process tried to bind production identity hold {address!r}')
        self.address = address


_lock = threading.Lock()
_armed: list[list[str]] = []
_installed = False


def _production_hold_name(address: Any) -> str | None:
    if isinstance(address, bytes):
        address = address.decode(errors='replace')
    if isinstance(address, str) and address.startswith(_PRODUCTION_PREFIX):
        return address[1:]
    return None


def _hook(event: str, args: tuple[Any, ...]) -> None:
    if not _armed or event != 'socket.bind' or len(args) < 2:
        return
    name = _production_hold_name(args[1])
    if name is None:
        return
    with _lock:
        if not _armed:
            return
        _armed[-1].append(name)
    if isinstance(args[0], socket.socket):
        args[0].close()
    raise ProductionIdentityHoldBound(name)


def _install() -> None:
    global _installed
    with _lock:
        if not _installed:
            sys.addaudithook(_hook)
            _installed = True


@contextlib.contextmanager
def guarding_production_holds() -> Iterator[list[str]]:
    """Arm a guard for the block; yield the names of the production binds it aborted."""
    _install()
    record: list[str] = []
    with _lock:
        _armed.append(record)
    try:
        yield record
    finally:
        with _lock:
            del _armed[next(i for i, armed in enumerate(_armed) if armed is record)]
