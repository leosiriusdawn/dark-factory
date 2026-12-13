"""Hold a task's identity groups, in-process and host-wide, under one deadline.

The in-process half is the caller's per-group asyncio.Lock (``lock_for``); the
host-wide half is the group's identity hold (backends/identity_holds.py), polled
on the event loop so no thread ever blocks. GraphitiBackend's identity-lock
methods are the public face of this module (plans/fm-cross-process-identity-exclusion-prd.md β).
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import random
from collections.abc import AsyncIterator, Callable, Iterable
from contextvars import ContextVar
from typing import Final

from fused_memory.backends.identity_holds import Hold, find_holder, hold_name, try_hold

_POLL_S: Final = 0.005

_HELD: ContextVar[frozenset[tuple[str, str]]] = ContextVar(
    'held_identity_groups', default=frozenset(),
)
_names_held_by_this_process: set[str] = set()


def _describe_holder(holder_pid: int | None) -> str:
    if holder_pid is None:
        return 'an unidentified process'
    if holder_pid == os.getpid():
        return f'pid {holder_pid} (this process)'
    return f'pid {holder_pid}'


class IdentityLockBusy(Exception):
    """A bounded wait for a group's identity lock expired.

    Expected contention, not a fault: the call touched nothing and is safe to
    retry.  ``group_id``, ``waited_s`` and ``holder_pid`` carry the refusal's
    evidence; ``holder_pid`` is None only when no holder was visible.
    """

    def __init__(self, group_id: str, waited_s: float, *, holder_pid: int | None) -> None:
        super().__init__(
            f'identity lock for group {group_id!r} is held by {_describe_holder(holder_pid)} '
            f'after waiting {waited_s:.3f}s; this call changed nothing and is safe to retry'
        )
        self.group_id = group_id
        self.waited_s = waited_s
        self.holder_pid = holder_pid


class IdentityLockReentry(RuntimeError):
    """The task holding a group's identity lock asked for it again.

    asyncio.Lock is not reentrant, so waiting would deadlock; refusing names
    the bug instead.
    """

    def __init__(self, group_id: str) -> None:
        super().__init__(
            f'identity lock for group {group_id!r} re-entered by the task holding it '
            '(or by a task spawned under that hold)'
        )
        self.group_id = group_id


def _validate_timeout(timeout: float | None) -> None:
    if timeout is not None and (
        isinstance(timeout, bool) or not isinstance(timeout, int | float) or not timeout > 0
    ):
        raise ValueError(
            f'identity_lock timeout must be None or a positive number of seconds, '
            f'got {timeout!r}'
        )


def held_here(namespace: str, group: str) -> bool:
    """Whether the current task holds *group* in *namespace*."""
    return (namespace, group) in _HELD.get()


class _Deadline:
    """One deadline on the loop clock, shared by every wait of one acquisition."""

    def __init__(self, timeout: float | None) -> None:
        self._loop = asyncio.get_running_loop()
        self._started = self._loop.time()
        self._expires = None if timeout is None else self._started + timeout

    def remaining(self) -> float | None:
        return None if self._expires is None else self._expires - self._loop.time()

    def waited(self) -> float:
        return self._loop.time() - self._started


async def _acquire_in_process(lock: asyncio.Lock, group: str, deadline: _Deadline) -> None:
    remaining = deadline.remaining()
    if remaining is None:
        await lock.acquire()
        return
    try:
        await asyncio.wait_for(lock.acquire(), remaining)
    except TimeoutError:
        raise IdentityLockBusy(group, deadline.waited(), holder_pid=os.getpid()) from None


async def _hold_host_wide(name: str, group: str, deadline: _Deadline) -> Hold:
    while True:
        hold = try_hold(name)
        if hold is not None:
            return hold
        remaining = deadline.remaining()
        if remaining is not None and remaining <= 0:
            holder = await asyncio.to_thread(find_holder, name)
            raise IdentityLockBusy(
                group, deadline.waited(), holder_pid=None if holder is None else holder.pid,
            )
        pause = _POLL_S * random.uniform(0.5, 1.5)
        await asyncio.sleep(pause if remaining is None else min(pause, remaining))


@contextlib.asynccontextmanager
async def hold_groups(
    namespace: str,
    groups: Iterable[str],
    *,
    lock_for: Callable[[str], asyncio.Lock],
    timeout: float | None,
) -> AsyncIterator[None]:
    """Hold every canonical group in *groups*: its in-process lock, then its host-wide hold.

    Both halves wait under one deadline of *timeout* seconds (None waits
    unbounded); on expiry :class:`IdentityLockBusy` names the holder and
    nothing stays acquired.  Re-entry by the holding task, or a task spawned
    under its hold, raises :class:`IdentityLockReentry`.
    """
    (group,) = groups
    _validate_timeout(timeout)
    held = _HELD.get()
    if (namespace, group) in held:
        raise IdentityLockReentry(group)
    deadline = _Deadline(timeout)
    name = hold_name(namespace, group)
    lock = lock_for(group)
    await _acquire_in_process(lock, group, deadline)
    try:
        hold = await _hold_host_wide(name, group, deadline)
        try:
            token = _HELD.set(held | {(namespace, group)})
            _names_held_by_this_process.add(name)
            try:
                yield
            finally:
                _HELD.reset(token)
                _names_held_by_this_process.discard(name)
        finally:
            hold.release()
    finally:
        lock.release()
