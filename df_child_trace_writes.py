"""The writes of one test unit's traced process tree, A8.4 of
plans/verify-result-cache-prd-a8-recorded-runs.md (leaf B).

:func:`read_unit_trace` reads a trace through ``df_child_trace.read_given``, asking it for the write
calls besides its reads, and turns each call handed back into what it did: a successful call is a
Write of each path it changes, a bind of a unix socket to a path among them, and a failed one,
which changed nothing, a probe of each path it names (``mkdir -p`` on an existing directory found
it, ``rm -f`` on an absent file did not). The
layering goes one way: df_child_trace never imports this module. UNIT_TRACE_CALLS are the
descriptor write calls strace's %file class does not cover, added to the traced set for this use
only, so A7's option set is unchanged.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import PurePosixPath
from types import MappingProxyType

from df_access_classes import PathAccessKind
from df_child_trace import (
    GivenAccess,
    GivenConnection,
    TracedCall,
    descriptor_argument,
    path_argument,
    read_given,
    socket_path_argument,
)

UNIT_TRACE_CALLS = ('fchmod', 'fchown', 'ftruncate', 'fsetxattr', 'fremovexattr')


@dataclass(frozen=True)
class _Target:
    """One path a write call changes: argument *path* anchored at directory-descriptor argument
    *descriptor* (None: the pid's working directory). With *path* None, or a NULL or empty path
    argument, the call works on the descriptor itself and changes its decorated path. With
    *address*, argument *path* is a socket address, and the path is the unix socket it names."""

    descriptor: int | None
    path: int | None
    address: bool = False


_HERE = (_Target(None, 0),)
_AT = (_Target(0, 1),)
_ON_DESCRIPTOR = (_Target(0, None),)
#: Every call that changes what is at a path, by the paths it changes. A rename changes its source
#: and its destination; a link and a symlink only the name they make, not what it points to.
_WRITE_CALLS: Mapping[str, tuple[_Target, ...]] = MappingProxyType({
    'open': _HERE, 'openat': _AT, 'openat2': _AT, 'creat': _HERE, 'truncate': _HERE,
    'mkdir': _HERE, 'mkdirat': _AT, 'rmdir': _HERE, 'unlink': _HERE, 'unlinkat': _AT,
    'mknod': _HERE, 'mknodat': _AT,
    'rename': (_Target(None, 0), _Target(None, 1)),
    'renameat': (_Target(0, 1), _Target(2, 3)), 'renameat2': (_Target(0, 1), _Target(2, 3)),
    'link': (_Target(None, 1),), 'linkat': (_Target(2, 3),),
    'symlink': (_Target(None, 1),), 'symlinkat': (_Target(1, 2),),
    'chmod': _HERE, 'fchmodat': _AT, 'fchmodat2': _AT,
    'chown': _HERE, 'lchown': _HERE, 'fchownat': _AT,
    'utime': _HERE, 'utimes': _HERE, 'futimesat': _AT, 'utimensat': _AT,
    'setxattr': _HERE, 'lsetxattr': _HERE, 'removexattr': _HERE, 'lremovexattr': _HERE,
    'bind': (_Target(None, 1, address=True),),
    **dict.fromkeys(UNIT_TRACE_CALLS, _ON_DESCRIPTOR),
})
_OPEN_CALLS = frozenset({'open', 'openat', 'openat2', 'creat'})


@dataclass(frozen=True)
class Write:
    """One path a successful call changed: the call, the path as the program gave it, the
    kernel's own path for it when the trace shows one, and the pid that made it."""

    call: str
    path: str
    resolved: str | None
    pid: int

    @property
    def opened(self) -> bool:
        """Whether the call opened the path for writing, rather than changing it by name."""
        return self.call in _OPEN_CALLS


@dataclass(frozen=True)
class UnitTrace:
    """What one test unit's trace says: read_given's accesses, with a probe for each path a
    failed write call named; its connections; each write in trace order; the inet ports the tree
    bound; every pid seen on a line of its own and those that ended; each line that could not be
    read whole; and each pid a successful clone in the trace returned."""

    accesses: tuple[GivenAccess, ...]
    connections: tuple[GivenConnection, ...]
    writes: tuple[Write, ...]
    bound_ports: frozenset[int]
    pids: frozenset[int]
    ended: frozenset[int]
    unparsed: tuple[str, ...]
    cloned: frozenset[int] = frozenset()

    @property
    def unended(self) -> frozenset[int]:
        """The pids the trace names, on a line of their own or as a clone's result, that it does
        not show ending."""
        return (self.pids | self.cloned) - self.ended


def read_unit_trace(data: bytes, root_cwd: PurePosixPath) -> UnitTrace:
    """Reads one test unit's strace output, of STRACE_OPTIONS widened by UNIT_TRACE_CALLS;
    *root_cwd* is the directory the unit's process started in."""
    given = read_given(data, root_cwd, also=frozenset(_WRITE_CALLS))
    writes: list[Write] = []
    probes: list[GivenAccess] = []
    unparsed: list[str] = []
    for traced in given.other_calls:
        try:
            changed = [_changed(traced, target) for target in _WRITE_CALLS.get(traced.call.name, ())]
        except (ValueError, IndexError):
            unparsed.append(traced.call.line)
            continue
        call = traced.call
        if call.succeeded:
            writes.extend(Write(call.name, path, resolved, call.pid) for path, resolved in changed)
        else:
            probes.extend(
                GivenAccess(path, PathAccessKind.PROBE, call.found, None, call.error, traced.program)
                for path, _ in changed
            )
    return UnitTrace(
        tuple(dict.fromkeys((*given.accesses, *probes))), given.connections, tuple(writes), given.bound_ports,
        given.pids, given.ended, (*given.unparsed, *unparsed), given.cloned,
    )


def _changed(traced: TracedCall, target: _Target) -> tuple[str, str | None]:
    """The path *target* names, as given, and the kernel's own path for it when the trace shows
    one: an open's result, or the descriptor a call works on."""
    index = target.path
    if target.address and index is not None:
        bound = socket_path_argument(traced, index)
        if bound is None:
            raise ValueError(f'{traced.call.name} names no unix socket path')
        return bound, None
    if index is None or traced.call.args[index] in ('NULL', '""'):
        if target.descriptor is None:
            raise ValueError(f'{traced.call.name} names neither a path nor a descriptor')
        path = descriptor_argument(traced, target.descriptor)
        return path, path
    given = path_argument(traced, target.descriptor, index)
    if given is None:
        raise ValueError(f'{traced.call.name} names an empty path')
    return given, traced.call.result_path() if traced.call.name in _OPEN_CALLS else None
