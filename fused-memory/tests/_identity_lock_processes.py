"""Real child processes contending for GraphitiBackend identity locks.

The parent side spawns a role (:func:`spawn_role`) and talks to it through
_identity_hold_children's own-time-bounded line reads and reaps. The child side
(:func:`child_main`) builds a real ``GraphitiBackend.with_driver`` over a
``FakeGraphAccess`` whose raw graphs record every write to one shared events
file, takes the role's locks, and prints its outcomes as JSON lines. A child
also echoes each ``identity_hold_foreign_wait`` log record verbatim, so the
parent can see the moment a child starts waiting on another process.

Every child names its hold namespace explicitly (``ns``), so no child ever
binds under the production namespace.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import subprocess
import sys
import threading
from collections.abc import Callable, Coroutine
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

from _fm_helpers import load_script_module
from _graph_access_fake import FakeGraphAccess
from _identity_hold_children import read_line, reap, spawn_python
from _width_guards import empty_registry_guard

from fused_memory.backends.graphiti_client import GraphitiBackend
from fused_memory.backends.identity_holds import hold_name, try_hold
from fused_memory.backends.identity_lock import (
    IdentityLockBusy,
    IdentityLockOrder,
    IdentityLockReentry,
)
from fused_memory.config.schema import FusedMemoryConfig
from fused_memory.maintenance import cross_graph_move
from fused_memory.maintenance.cross_graph_move import delete_source_node

__all__ = [
    'CHILD_START_BUDGET_S',
    'FOREIGN_WAIT_PREFIX',
    'child_main',
    'first_line',
    'outcomes',
    'read_events',
    'reap_fresh',
    'release',
    'spawn_role',
]

FOREIGN_WAIT_PREFIX = 'identity_hold_foreign_wait'
CHILD_START_BUDGET_S = 30.0

_TESTS_DIR = Path(__file__).resolve().parent
_CHILD_BODY = f'''
import sys
sys.path.insert(0, {str(_TESTS_DIR)!r})
from _identity_lock_processes import child_main
child_main(sys.argv[1:])
'''


# ---------------------------------------------------------------------------
# Parent side
# ---------------------------------------------------------------------------


def spawn_role(role: str, *args: str) -> subprocess.Popen[str]:
    """A child running *role* with *args*; see :func:`child_main` for each role's argv."""
    return spawn_python(_CHILD_BODY, role, *args)


def first_line(child: subprocess.Popen[str]) -> str:
    """The child's first line, with room for its interpreter to import the backend."""
    return read_line(child, budget=CHILD_START_BUDGET_S)


def reap_fresh(child: subprocess.Popen[str]) -> int:
    """Reap a child whose first line was never read, with room for its interpreter's start-up."""
    return reap(child, budget=CHILD_START_BUDGET_S)


def release(child: subprocess.Popen[str]) -> None:
    """Send the one stdin line a blocked role waits for."""
    assert child.stdin is not None
    child.stdin.write('go\n')
    child.stdin.flush()


def outcomes(output: str) -> list[dict[str, Any]]:
    """The JSON outcome lines in a child's *output*, in order."""
    return [json.loads(line) for line in output.splitlines() if line.startswith('{')]


def read_events(path: Path) -> list[str]:
    """The shared events file's lines, in append order; none when no child wrote one."""
    return path.read_text().splitlines() if path.exists() else []


# ---------------------------------------------------------------------------
# Child side
# ---------------------------------------------------------------------------


def append_event(path: str, label: str, op: str) -> None:
    """Append one ``'<label> <op>'`` line; O_APPEND keeps concurrent writers' lines whole."""
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
    try:
        os.write(fd, f'{label} {op}\n'.encode())
    finally:
        os.close(fd)


class RecordingRawGraph:
    """A raw falkordb-shaped graph that records each write as ``'<label> query'`` or ``'<label> delete'``.

    Reads record nothing and answer no rows.
    """

    def __init__(self, events_path: str, label: str) -> None:
        self._events_path = events_path
        self._label = label

    async def query(self, *_args: Any) -> MagicMock:
        append_event(self._events_path, self._label, 'query')
        return MagicMock(result_set=[])

    async def ro_query(self, *_args: Any, **_kwargs: Any) -> MagicMock:
        return MagicMock(result_set=[])

    async def delete(self, *_args: Any) -> None:
        append_event(self._events_path, self._label, 'delete')


def _emit(payload: dict[str, Any]) -> None:
    print(json.dumps(payload, sort_keys=True), flush=True)


def _echo_foreign_waits() -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter('%(message)s'))
    handler.addFilter(lambda record: record.getMessage().startswith(FOREIGN_WAIT_PREFIX))
    lock_logger = logging.getLogger('fused_memory.backends.identity_lock')
    lock_logger.addHandler(handler)
    lock_logger.setLevel(logging.INFO)


def _wait_for_parent() -> None:
    sys.stdin.readline()


def _backend(
    ns: str, events_path: str, label: str, groups: list[str], **bounds: float,
) -> GraphitiBackend:
    config = FusedMemoryConfig()
    for leaf, value in bounds.items():
        setattr(config.identity_lock, leaf, value)
    return GraphitiBackend.with_driver(
        config,
        MagicMock(),
        registered_graph_ids=(),
        graph_access=FakeGraphAccess({g: RecordingRawGraph(events_path, label) for g in groups}),
        width_guard=empty_registry_guard(config),
        hold_namespace=ns,
    )


def _busy_outcome(busy: IdentityLockBusy) -> dict[str, Any]:
    return {
        'outcome': 'busy',
        'error': type(busy).__name__,
        'group_id': busy.group_id,
        'waited_s': busy.waited_s,
        'holder_pid': busy.holder_pid,
    }


async def _hold(ns: str, group: str, events_path: str, label: str) -> None:
    """argv: ns group events label. Holds *group*, prints held, waits for one stdin line."""
    backend = _backend(ns, events_path, label, [group])
    async with backend.identity_lock(group, timeout=None):
        append_event(events_path, label, 'enter')
        _emit({'outcome': 'held', 'pid': os.getpid()})
        _wait_for_parent()
        append_event(events_path, label, 'exit')


async def _move(ns: str, group: str, events_path: str, label: str, bound: str) -> None:
    """argv: ns group events label bound. delete_source_node under a MAINTENANCE bound."""
    _echo_foreign_waits()
    backend = _backend(
        ns, events_path, label, [group], maintenance_acquire_timeout_seconds=float(bound),
    )
    try:
        await delete_source_node(backend, 'n1', group, relationships_seen=frozenset())
    except IdentityLockBusy as busy:
        _emit(_busy_outcome(busy))
        return
    _emit({'outcome': 'done'})


RawSite = Callable[[GraphitiBackend, str], Coroutine[Any, Any, object]]

_SCRIPTS_DIR = _TESTS_DIR.parent / 'scripts'


def _script(name: str) -> Any:
    return load_script_module(_SCRIPTS_DIR / f'{name}.py', mod_name=name)


_RAW_SITES: dict[str, RawSite] = {
    'rekey': lambda backend, group: cross_graph_move.rekey_node_in_place(backend, 'n1', group, group),
    'junk_key': lambda backend, group: _script('consolidate_namespace_families').delete_junk_key(
        backend, group, 0,
    ),
    'purge': lambda backend, group: _script('purge_knowlive_namespace').purge_graphiti_namespace(
        backend, group,
    ),
}


async def _raw_site(ns: str, group: str, events_path: str, label: str, bound: str, site: str) -> None:
    """argv: ns group events label bound site. One raw identity write site on *group* under a MAINTENANCE bound."""
    _echo_foreign_waits()
    backend = _backend(
        ns, events_path, label, [group], maintenance_acquire_timeout_seconds=float(bound),
    )
    try:
        await _RAW_SITES[site](backend, group)
    except IdentityLockBusy as busy:
        _emit(_busy_outcome(busy))
        return
    _emit({'outcome': 'done'})


async def _request(ns: str, events_path: str, label: str, inside: str, *groups: str) -> None:
    """argv: ns events label inside group... Prints ready, waits for go, then holds every group.

    *inside* is ``pause`` to print entered and wait for a second go inside the
    hold, or ``through`` to leave the hold at once.
    """
    _echo_foreign_waits()
    backend = _backend(ns, events_path, label, list(groups))
    _emit({'outcome': 'ready'})
    _wait_for_parent()
    async with backend.identity_locks(groups, timeout=None):
        append_event(events_path, label, 'enter')
        if inside == 'pause':
            _emit({'outcome': 'entered'})
            _wait_for_parent()
        append_event(events_path, label, 'exit')
    _emit({'outcome': 'done'})


async def _two_backends(ns: str, group: str, events_path: str, bound: str) -> None:
    """argv: ns group events bound. Backends A and B of one process contend for *group*."""
    backend_a = _backend(ns, events_path, 'A', [group])
    backend_b = _backend(ns, events_path, 'B', [group])
    entered, done = asyncio.Event(), asyncio.Event()
    reentry: dict[str, Any] = {}

    async def a_holds() -> None:
        async with backend_a.identity_lock(group, timeout=None):
            try:
                async with backend_b.identity_lock(group, timeout=float(bound)):
                    reentry['outcome'] = 'entered'
            except IdentityLockReentry as exc:
                reentry.update(outcome='refused', error=type(exc).__name__, group_id=exc.group_id)
            entered.set()
            await done.wait()

    holder = asyncio.create_task(a_holds())
    await entered.wait()
    try:
        async with backend_b.identity_lock(group, timeout=float(bound)):
            _emit({'case': 'b_waits', 'outcome': 'entered'})
    except IdentityLockBusy as busy:
        _emit({'case': 'b_waits', 'pid': os.getpid(), **_busy_outcome(busy)})
    _emit({'case': 'a_reenters_through_b', **reentry})
    done.set()
    await holder


async def _order(ns: str, events_path: str) -> None:
    """argv: ns events. Holding 'b', asks for 'a'; reports the refusal and whether 'a' stayed free."""
    backend = _backend(ns, events_path, 'O', ['a', 'b'])
    async with backend.identity_lock('b', timeout=None):
        try:
            async with backend.identity_lock('a', timeout=None):
                _emit({'outcome': 'entered'})
                return
        except IdentityLockOrder as exc:
            probe = try_hold(hold_name(ns, 'a'))
            if probe is not None:
                probe.release()
            _emit({
                'outcome': 'refused',
                'error': type(exc).__name__,
                'group_id': exc.group_id,
                'held': list(exc.held),
                'a_free_afterwards': probe is not None,
            })


def _resources() -> dict[str, int]:
    return {'fds': len(os.listdir('/proc/self/fd')), 'threads': threading.active_count()}


async def _cancel(ns: str, group: str, events_path: str, wait_s: str) -> None:
    """argv: ns group events wait_s. An unbounded wait cancelled after *wait_s*; reports resources."""
    backend = _backend(ns, events_path, 'C', [group])
    before = _resources()
    try:
        async with asyncio.timeout(float(wait_s)):
            async with backend.identity_lock(group, timeout=None):
                _emit({'outcome': 'entered'})
                return
    except TimeoutError:
        pass
    _emit({'outcome': 'cancelled', 'before': before, 'after': _resources()})
    _wait_for_parent()


_ROLES: dict[str, Callable[..., Coroutine[Any, Any, None]]] = {
    'hold': _hold,
    'move': _move,
    'raw_site': _raw_site,
    'request': _request,
    'two_backends': _two_backends,
    'order': _order,
    'cancel': _cancel,
}


def child_main(argv: list[str]) -> None:
    """Run the role named by ``argv[0]`` with the rest of *argv* as its arguments."""
    role, *args = argv
    asyncio.run(_ROLES[role](*args))
