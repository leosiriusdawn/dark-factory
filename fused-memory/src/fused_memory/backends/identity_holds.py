"""Host-wide exclusion of one group's identity writes, held as a listening abstract Unix socket.

Contract C1 of plans/fm-cross-process-identity-exclusion-prd.md.
"""

from __future__ import annotations

import errno as errno_codes
import hashlib
import os
import re
import socket
import threading
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Final

from shared.proc_group import read_stat_fields

PRODUCTION_NAMESPACE: Final = 'fused-memory'
MAX_NAME_BYTES: Final = 107
MAX_NAMESPACE_BYTES: Final = 32

_DIGEST_HEX_CHARS: Final = 32
_DIGEST_PATTERN: Final = re.compile(f'[0-9a-f]{{{_DIGEST_HEX_CHARS}}}')
_VERBATIM_TAG: Final = 'identity:'
_DIGEST_TAG: Final = 'identity-digest:'

_PROC: Final = Path('/proc')
_UNIX_SOCKET_TABLE: Final = _PROC / 'net' / 'unix'
_LISTENING_FLAGS: Final = b'00010000'
_TABLE_READS: Final = 3

_scoped: str | None = None


class IdentityHoldUnavailable(RuntimeError):
    """The host refused the socket a hold needs, for a reason other than another holder."""

    def __init__(self, name: str, errno: int | None) -> None:
        reason = 'no errno' if errno is None else os.strerror(errno)
        super().__init__(f'identity hold {name!r} unavailable: errno {errno} ({reason})')
        self.name = name
        self.errno = errno


@dataclass(frozen=True)
class Holder:
    pid: int
    state: str


def _validate_namespace(namespace: str) -> None:
    if not namespace:
        raise ValueError(f'identity hold namespace must be non-empty, got {namespace!r}')
    if not namespace.isprintable():
        raise ValueError(f'identity hold namespace must be printable, got {namespace!r}')
    if ':' in namespace:
        raise ValueError(f"identity hold namespace must not contain ':', got {namespace!r}")
    if len(namespace.encode()) > MAX_NAMESPACE_BYTES:
        raise ValueError(
            f'identity hold namespace must be at most {MAX_NAMESPACE_BYTES} UTF-8 bytes, '
            f'got {namespace!r}'
        )


def _fits_verbatim(name: str) -> bool:
    return name.isprintable() and len(name.encode()) <= MAX_NAME_BYTES


def hold_name(namespace: str, group: str) -> str:
    """The abstract socket name holding *group* in *namespace*: verbatim when it fits,
    else a namespaced digest of the whole verbatim name."""
    _validate_namespace(namespace)
    if not group:
        raise ValueError(f'identity hold group must be non-empty, got {group!r}')
    verbatim = f'{namespace}:{_VERBATIM_TAG}{group}'
    if _fits_verbatim(verbatim):
        return verbatim
    digest = hashlib.sha256(verbatim.encode()).hexdigest()[:_DIGEST_HEX_CHARS]
    return f'{namespace}:{_DIGEST_TAG}{digest}'


def default_namespace() -> str:
    return _scoped or PRODUCTION_NAMESPACE


@contextmanager
def scoped_namespace(ns: str) -> Iterator[None]:
    """Make *ns* the default namespace for the block. The test suite is its only user."""
    global _scoped
    _validate_namespace(ns)
    if ns == PRODUCTION_NAMESPACE:
        raise ValueError(f'scoped_namespace refuses the production namespace {ns!r}')
    previous = _scoped
    _scoped = ns
    try:
        yield
    finally:
        _scoped = previous


@dataclass(frozen=True)
class Hold:
    """A held name. Keep it referenced while held: dropping the last reference
    closes the socket and releases it. Process death releases it too. Never fork
    without exec while holding one."""

    name: str
    _socket: socket.socket = field(repr=False, compare=False)

    def release(self) -> None:
        self._socket.close()


def try_hold(name: str) -> Hold | None:
    """Take *name* host-wide without blocking; None if another socket holds it."""
    if not _fits_verbatim(name):
        raise ValueError(f'not an identity hold name (over {MAX_NAME_BYTES} bytes or non-printable): {name!r}')
    try:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    except OSError as exc:
        raise IdentityHoldUnavailable(name, exc.errno) from exc
    try:
        sock.bind('\0' + name)
        sock.listen(0)
    except OSError as exc:
        sock.close()
        if exc.errno == errno_codes.EADDRINUSE:
            return None
        raise IdentityHoldUnavailable(name, exc.errno) from exc
    return Hold(name, sock)


def find_holder(name: str) -> Holder | None:
    """The process holding *name*, or None when it is unheld or its holder is not visible.

    Sync /proc file reads, never a connect: async callers run it via asyncio.to_thread (INV-8).
    """
    table = _listening_table(stop_at=name)
    inode = table.get(name)
    if inode is None:
        _pid_cache.prune(table)
        return None
    return _holder(_holder_pids({name: inode}).get(name))


def held_names(namespace: str | None = None) -> list[tuple[str, Holder | None]]:
    """Every held identity name, in *namespace* or in all namespaces, sorted, with its holder.

    Sync /proc file reads, never a connect: async callers run it via asyncio.to_thread (INV-8).
    """
    if namespace is not None:
        _validate_namespace(namespace)
    table = _listening_table()
    _pid_cache.prune(table)
    wanted = {
        name: inode
        for name, inode in table.items()
        if (found := _identity_namespace(name)) is not None and namespace in (None, found)
    }
    pids = _holder_pids(wanted)
    return [(name, _holder(pids.get(name))) for name in sorted(wanted)]


def _identity_namespace(name: str) -> str | None:
    """The namespace of an identity hold name, or None when *name* is not one."""
    namespace, sep, rest = name.partition(':')
    if not sep:
        return None
    try:
        _validate_namespace(namespace)
    except ValueError:
        return None
    if rest.startswith(_VERBATIM_TAG) and len(rest) > len(_VERBATIM_TAG):
        return namespace
    if rest.startswith(_DIGEST_TAG) and _DIGEST_PATTERN.fullmatch(rest[len(_DIGEST_TAG):]):
        return namespace
    return None


def _listening_table(*, stop_at: str | None = None) -> dict[str, int]:
    """Listening abstract socket names mapped to their inodes: the union of back-to-back reads.

    One read of /proc/net/unix arrives in chunks and can drop an entry that a
    concurrent close shifted, but never invents one, so the union is safe.
    Reading stops early once *stop_at* has appeared.
    """
    union: dict[str, int] = {}
    for _ in range(_TABLE_READS):
        union.update(_read_listening_table())
        if stop_at is not None and stop_at in union:
            break
    return union


def _read_listening_table() -> dict[str, int]:
    table: dict[str, int] = {}
    for line in _UNIX_SOCKET_TABLE.read_bytes().splitlines():
        fields = line.split(maxsplit=7)
        if len(fields) != 8 or fields[3] != _LISTENING_FLAGS or not fields[7].startswith(b'@'):
            continue
        try:
            name = fields[7][1:].decode()
        except UnicodeDecodeError:
            continue
        table[name] = int(fields[6])
    return table


def _socket_link(inode: int) -> str:
    return f'socket:[{inode}]'


def _fd_links(pid: str) -> Iterator[str]:
    fd_dir = f'{_PROC}/{pid}/fd'
    try:
        fds = os.listdir(fd_dir)
    except OSError:
        return
    for fd in fds:
        try:
            yield os.readlink(f'{fd_dir}/{fd}')
        except OSError:
            continue


def _scan_pids_by_inode(inodes: set[int]) -> dict[int, int]:
    """One pass over every readable /proc/<pid>/fd, mapping each wanted socket inode to its pid."""
    wanted = {_socket_link(inode): inode for inode in inodes}
    found: dict[int, int] = {}
    if not wanted:
        return found
    for pid in os.listdir(_PROC):
        if not pid.isdigit():
            continue
        for link in _fd_links(pid):
            inode = wanted.get(link)
            if inode is not None:
                found.setdefault(inode, int(pid))
        if len(found) == len(wanted):
            break
    return found


class _PidCache:
    """Holder pids keyed on (name, socket inode); a hit counts only once re-validated."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._pids: dict[tuple[str, int], int] = {}

    def lookup(self, name: str, inode: int) -> int | None:
        with self._lock:
            pid = self._pids.get((name, inode))
        if pid is None:
            return None
        if _socket_link(inode) in _fd_links(str(pid)):
            return pid
        self.forget(name, inode)
        return None

    def store(self, name: str, inode: int, pid: int) -> None:
        with self._lock:
            self._pids[(name, inode)] = pid

    def forget(self, name: str, inode: int) -> None:
        with self._lock:
            self._pids.pop((name, inode), None)

    def prune(self, table: Mapping[str, int]) -> None:
        with self._lock:
            self._pids = {key: pid for key, pid in self._pids.items() if table.get(key[0]) == key[1]}


_pid_cache = _PidCache()


def _holder_pids(entries: Mapping[str, int]) -> dict[str, int]:
    """Holder pids for the given name -> inode entries, cache first, then one /proc scan."""
    pids: dict[str, int] = {}
    missing: dict[str, int] = {}
    for name, inode in entries.items():
        pid = _pid_cache.lookup(name, inode)
        if pid is None:
            missing[name] = inode
        else:
            pids[name] = pid
    scanned = _scan_pids_by_inode(set(missing.values()))
    for name, inode in missing.items():
        pid = scanned.get(inode)
        if pid is not None:
            _pid_cache.store(name, inode, pid)
            pids[name] = pid
    return pids


def _holder(pid: int | None) -> Holder | None:
    if pid is None:
        return None
    fields = read_stat_fields(_PROC / str(pid), skip_malformed=True)
    return None if fields is None else Holder(pid=pid, state=fields.state)
