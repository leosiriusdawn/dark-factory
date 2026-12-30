"""Hold a task's identity groups, in-process and host-wide, under one deadline.

The in-process half is the caller's per-group asyncio.Lock (``lock_for``, which
for a GraphitiBackend is :func:`in_process_lock`, shared by every backend of
one namespace in this process); the host-wide half is the group's identity hold (backends/identity_holds.py), polled
on the event loop so no thread ever blocks. GraphitiBackend's identity-lock
methods are the public face of this module (plans/fm-cross-process-identity-exclusion-prd.md β).
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import random
import weakref
from collections.abc import AsyncIterator, Callable, Iterable
from contextvars import ContextVar
from typing import Final

from fused_memory.backends.identity_holds import Hold, Holder, find_holder, hold_name, try_hold

logger = logging.getLogger(__name__)

_POLL_S: Final = 0.005
_POLL_JITTER: Final = (0.5, 1.5)

#: How long a releaser that will take the same groups again stays out, so that
#: every waiter polling the host-wide holds polls at least once while they are
#: free: twice the longest poll pause, the second covering the probe's bind and
#: loop latency.
HANDOFF_GAP_S: Final = 2 * _POLL_S * _POLL_JITTER[1]

_HELD: ContextVar[frozenset[tuple[str, str]]] = ContextVar(
    'held_identity_groups', default=frozenset(),
)
_names_held_by_this_process: set[str] = set()
_in_process_locks: weakref.WeakValueDictionary[tuple[str, str], asyncio.Lock] = (
    weakref.WeakValueDictionary()
)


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


class IdentityLockOrder(RuntimeError):
    """A task holding identity groups asked for one that sorts at or below them.

    Two tasks taking groups in different orders can deadlock, so every task
    takes groups in ascending order; ``held`` is what it already held, sorted.
    """

    def __init__(self, group_id: str, held: tuple[str, ...]) -> None:
        super().__init__(
            f'identity lock for group {group_id!r} requested while holding {list(held)!r}; '
            'groups must be taken in ascending order, so take them together through '
            'identity_locks'
        )
        self.group_id = group_id
        self.held = held


class ForeignHoldDeferred(Exception):
    """Another process held a group's host-wide name for the whole defer window.

    Raised only to a caller that passed ``defer_foreign_after`` (the
    durable-queue worker): its queued write was deferred, not attempted, and
    nothing stays acquired.  ``window_s`` is the window that expired.
    """

    def __init__(self, group_id: str, *, window_s: float) -> None:
        super().__init__(
            f'identity hold for group {group_id!r} is held by another process past the '
            f'{window_s:.3f}s defer window; the queued write was deferred, not attempted'
        )
        self.group_id = group_id
        self.window_s = window_s


def _validate_wait(parameter: str, seconds: float | None) -> None:
    if seconds is not None and (
        isinstance(seconds, bool) or not isinstance(seconds, int | float) or not seconds > 0
    ):
        raise ValueError(
            f'identity_lock {parameter} must be None or a positive number of seconds, '
            f'got {seconds!r}'
        )


def in_process_lock(namespace: str, group: str) -> asyncio.Lock:
    """The in-process lock of *group* in *namespace*, one per process.

    Keyed like the held set and the host-wide holds, so two backends of one
    namespace wait on each other's in-process half rather than each sitting on
    its own while it waits on the other's host-wide hold.  A lock nobody holds,
    waits on or references is dropped and recreated on next use.
    """
    key = (namespace, group)
    lock = _in_process_locks.get(key)
    if lock is None:
        lock = asyncio.Lock()
        _in_process_locks[key] = lock
    return lock


def held_here(namespace: str, group: str) -> bool:
    """Whether the current task holds *group* in *namespace*."""
    return (namespace, group) in _HELD.get()


def _host_wide_name(namespace: str, group: str) -> str | None:
    """*group*'s host-wide hold name, or None for the empty group of legacy queue rows.

    identity_holds.hold_name refuses the empty group, so it has no host-wide
    name: it is held in-process only, never foreign and never has a holder.
    """
    return hold_name(namespace, group) if group else None


def foreign_hold(namespace: str, group: str) -> bool:
    """Whether another process holds *group*'s host-wide name in *namespace*, without waiting.

    A hold of this process, by any task, is never foreign, and the empty group
    has no host-wide name to hold.  The probe binds the name and releases it at
    once when it is free; IdentityHoldUnavailable propagates.
    """
    name = _host_wide_name(namespace, group)
    if name is None or name in _names_held_by_this_process:
        return False
    probe = try_hold(name)
    if probe is None:
        return True
    probe.release()
    return False


def identity_holder(namespace: str, group: str) -> Holder | None:
    """The process holding *group*'s host-wide name in *namespace*, or None when none is visible.

    The empty group has no host-wide name, so it has no holder.  Sync /proc
    reads: async callers run it via asyncio.to_thread (INV-8).
    """
    name = _host_wide_name(namespace, group)
    return None if name is None else find_holder(name)


class _Deadline:
    """One deadline on the loop clock, shared by every wait of one acquisition."""

    def __init__(self, timeout: float | None) -> None:
        self._loop = asyncio.get_running_loop()
        self._started = self._loop.time()
        self._expires = None if timeout is None else self._started + timeout

    def remaining(self) -> float | None:
        return None if self._expires is None else self._expires - self._loop.time()

    def expired(self) -> bool:
        remaining = self.remaining()
        return remaining is not None and remaining <= 0

    def waited(self) -> float:
        return self._loop.time() - self._started


def _poll_pause(*deadlines: _Deadline) -> float:
    """A jittered poll pause, cut short so that no deadline is overslept."""
    pause = _POLL_S * random.uniform(*_POLL_JITTER)
    return min([pause, *(r for d in deadlines if (r := d.remaining()) is not None)])


async def _acquire_in_process(lock: asyncio.Lock, group: str, deadline: _Deadline) -> None:
    remaining = deadline.remaining()
    if remaining is None:
        await lock.acquire()
        return
    try:
        await asyncio.wait_for(lock.acquire(), remaining)
    except TimeoutError:
        raise IdentityLockBusy(group, deadline.waited(), holder_pid=os.getpid()) from None


def _refuse_reentry_or_disorder(
    namespace: str, groups: list[str], held: frozenset[tuple[str, str]],
) -> None:
    for group in groups:
        if (namespace, group) in held:
            raise IdentityLockReentry(group)
    held_in_namespace = tuple(sorted(g for ns, g in held if ns == namespace))
    for group in groups:
        if held_in_namespace and group <= held_in_namespace[-1]:
            raise IdentityLockOrder(group, held_in_namespace)


def _try_hold_all(names: dict[str, str]) -> tuple[list[Hold], str | None]:
    """Every name's hold, or none of them and the group that refused."""
    holds: list[Hold] = []
    with contextlib.ExitStack() as taken:
        for group, name in names.items():
            hold = try_hold(name)
            if hold is None:
                return [], group
            taken.callback(hold.release)
            holds.append(hold)
        taken.pop_all()
    return holds, None


def _log_foreign_wait(namespace: str, group: str, name: str) -> None:
    logger.info('identity_hold_foreign_wait: %s', json.dumps({
        'group': group,
        'name': name,
        'namespace': namespace,
        'pid': os.getpid(),
    }, sort_keys=True))


async def _hold_all_host_wide(
    namespace: str,
    names: dict[str, str],
    deadline: _Deadline,
    defer_foreign_after: float | None,
) -> list[Hold]:
    defer = _Deadline(defer_foreign_after)
    waiting = False
    while True:
        holds, refused = _try_hold_all(names)
        if refused is None:
            return holds
        if not waiting:
            waiting = True
            _log_foreign_wait(namespace, refused, names[refused])
        if deadline.expired():
            holder = await asyncio.to_thread(find_holder, names[refused])
            raise IdentityLockBusy(
                refused, deadline.waited(), holder_pid=None if holder is None else holder.pid,
            )
        if defer_foreign_after is not None and defer.expired():
            raise ForeignHoldDeferred(refused, window_s=defer_foreign_after)
        await asyncio.sleep(_poll_pause(deadline, defer))


@contextlib.asynccontextmanager
async def hold_groups(
    namespace: str,
    groups: Iterable[str],
    *,
    lock_for: Callable[[str], asyncio.Lock],
    timeout: float | None,
    defer_foreign_after: float | None = None,
) -> AsyncIterator[None]:
    """Hold every canonical group in *groups*: the in-process locks in sorted order,
    then the host-wide holds all-or-none.

    Both halves wait under one deadline of *timeout* seconds (None waits
    unbounded); on expiry :class:`IdentityLockBusy` names the holder and
    nothing stays acquired.  *defer_foreign_after* bounds the host-wide half
    alone, from the moment the in-process locks are held: a name still held
    by another process when it expires raises :class:`ForeignHoldDeferred`,
    again with nothing acquired.  Whichever bound expires first decides.

    Before anything is acquired, re-entry by the holding task (or a task
    spawned under its hold) raises :class:`IdentityLockReentry`, and a group
    sorting at or below one the task already holds raises
    :class:`IdentityLockOrder`.

    The first time the host-wide half finds a name held, the acquisition logs
    one ``identity_hold_foreign_wait`` record; the holder is named only on
    refusal, so a wait reads no /proc.

    The empty group, which legacy durable-queue rows still carry, has no
    host-wide name (:func:`_host_wide_name`), so it is held in-process only.
    """
    ordered = sorted(set(groups))
    _validate_wait('timeout', timeout)
    _validate_wait('defer_foreign_after', defer_foreign_after)
    held = _HELD.get()
    _refuse_reentry_or_disorder(namespace, ordered, held)
    names = {
        group: name for group in ordered if (name := _host_wide_name(namespace, group)) is not None
    }
    deadline = _Deadline(timeout)
    async with contextlib.AsyncExitStack() as stack:
        for group in ordered:
            lock = lock_for(group)
            await _acquire_in_process(lock, group, deadline)
            stack.callback(lock.release)
        for hold in await _hold_all_host_wide(namespace, names, deadline, defer_foreign_after):
            stack.callback(hold.release)
        token = _HELD.set(held | {(namespace, group) for group in ordered})
        _names_held_by_this_process.update(names.values())
        try:
            yield
        finally:
            _HELD.reset(token)
            _names_held_by_this_process.difference_update(names.values())
