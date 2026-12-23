"""The one process-wide interception of side-effecting entry points, delivering typed calls to listeners.

``_ENTRY_POINTS`` is the full list of what is intercepted. The rules a call is
delivered by: ``docs/test-cost-classes.md`` § "What the raiser intercepts". STDLIB
ONLY, and imports neither plugin that listens to it (``df_pytest_cost_class.py``,
``df_verify_cache_plugin.py``). ``entry_point_wrapper`` and ``is_entry_point_wrapper``
name the functions that call an entry point on their caller's behalf, this layer's own included.
"""
from __future__ import annotations

import _posixsubprocess
import asyncio
import builtins
import contextlib
import functools
import glob
import inspect
import io
import ipaddress
import itertools
import linecache
import os
import pathlib
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Collection, Iterator, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from types import CodeType, FrameType, MappingProxyType
from typing import Any, TypeVar

RawPath = str | bytes | os.PathLike[str] | os.PathLike[bytes]


class SpawnEntry(StrEnum):
    """The entry point a process start came through."""

    POPEN = 'subprocess.Popen'
    SYSTEM = 'os.system'
    POSIX_SPAWN = 'os.posix_spawn'
    POSIX_SPAWNP = 'os.posix_spawnp'


@dataclass(frozen=True)
class Spawn:
    """A process start through *entry*: *args* as the spawner received them (a str stays one str)."""

    args: str | tuple[str, ...]
    shell: bool
    executable: str | None = None
    cwd: str | None = None
    env: Mapping[str, str] | None = field(default=None, hash=False)
    entry: SpawnEntry = field(kw_only=True)


@dataclass(frozen=True)
class Fork:
    """A bare ``os.fork``: no argv, no cwd."""


@dataclass(frozen=True)
class Exec:
    """An ``os.execv``/``os.execve``, which replaces the process: delivered before the call, so
    only a failed exec leaves a process to act on it. *path* is the open descriptor of an
    ``os.execve`` given one (fexecve)."""

    path: str | int
    args: tuple[str, ...]


@dataclass(frozen=True)
class ForkExec:
    """A direct call of ``_posixsubprocess.fork_exec``, as multiprocessing's spawn and forkserver
    start methods make: *args* as given, *executables* the candidates it tries in turn. Popen
    never comes through here, since subprocess binds the function at its own import."""

    args: tuple[str, ...]
    executables: tuple[str, ...]


@dataclass(frozen=True)
class _SocketCall:
    family: int
    address: object

    @property
    def endpoint(self) -> tuple[str, int] | None:
        """The (host, port) of an AF_INET/AF_INET6 *address*, an IPv4-mapped host as its IPv4 form."""
        if self.family not in (socket.AF_INET, socket.AF_INET6):
            return None
        if not isinstance(self.address, tuple) or len(self.address) < 2:
            return None
        host, port = self.address[0], self.address[1]
        if isinstance(host, bytes):
            host = host.decode('ascii', 'replace')
        if not isinstance(host, str) or not isinstance(port, int):
            return None
        mapped = getattr(_ip_address(host), 'ipv4_mapped', None)
        return (host if mapped is None else str(mapped)), port

    @property
    def is_loopback(self) -> bool:
        endpoint = self.endpoint
        if endpoint is None:
            return False
        address = _ip_address(endpoint[0])
        return endpoint[0] == 'localhost' or (address is not None and address.is_loopback)


def _ip_address(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    try:
        return ipaddress.ip_address(host)
    except ValueError:
        return None


@dataclass(frozen=True)
class Connect(_SocketCall):
    """A socket connect to *address* in *family*."""


@dataclass(frozen=True)
class Bind(_SocketCall):
    """A socket bind, delivered after it with the address the socket was bound to."""


@dataclass(frozen=True)
class Sleep:
    """A sleep of *seconds*; *loop* is the running event loop an ``asyncio.sleep`` waits on, None for a blocking sleep."""

    seconds: float
    loop: asyncio.AbstractEventLoop | None = field(default=None, compare=False)


@dataclass(frozen=True)
class Walk:
    """A tree walk from *root*; a relative root is relative to the process cwd."""

    root: str


@dataclass(frozen=True)
class Read:
    """An open for reading of *path*; *base* is the directory a ``dir_fd`` anchors a relative path at."""

    path: RawPath
    base: str | None = None


@dataclass(frozen=True)
class SourceLines:
    """A ``linecache`` lookup of *filename*, which may name no file (``'<string>'``).

    Its own kind because linecache reads through tokenize's import-time ``open``, or
    answers from its cache, so ``inspect.getsource`` of a body the test never calls is
    seen only here (pinned in ``orchestrator/tests/test_verify_cache_plugin.py``).
    """

    filename: str


@dataclass(frozen=True)
class Probe:
    """An existence or metadata probe of *path* through a library helper."""

    path: RawPath
    base: str | None = None


@dataclass(frozen=True)
class Stat:
    """A direct ``os.stat``/``os.lstat`` of *path*."""

    path: RawPath
    base: str | None = None


@dataclass(frozen=True)
class Listing:
    """A listing of the directory *path*."""

    path: RawPath


Call = Spawn | Fork | Exec | ForkExec | Connect | Bind | Sleep | Walk | Read | SourceLines | Probe | Stat | Listing
Listener = Callable[[Call, FrameType | None], None]
Parse = Callable[..., Call | None]


def _is_path(value: object) -> bool:
    return isinstance(value, str | bytes | os.PathLike)


_EXECUTE_CHILD_SIGNATURE = inspect.signature(vars(subprocess.Popen)['_execute_child'])


def _popen_spawn(self: subprocess.Popen[Any], *args: Any, **kwargs: Any) -> Spawn:
    bound = _EXECUTE_CHILD_SIGNATURE.bind(self, *args, **kwargs).arguments
    given, executable, cwd = bound['args'], bound['executable'], bound['cwd']
    return Spawn(
        args=os.fsdecode(given) if _is_path(given) else tuple(os.fsdecode(arg) for arg in given),
        shell=bool(bound['shell']),
        executable=None if executable is None else os.fsdecode(executable),
        cwd=None if cwd is None else os.fsdecode(cwd),
        env=bound['env'],
        entry=SpawnEntry.POPEN,
    )


def _system_spawn(command: str | bytes) -> Spawn:
    return Spawn(args=os.fsdecode(command), shell=True, entry=SpawnEntry.SYSTEM)


def _posix_spawn_of(entry: SpawnEntry) -> Parse:
    def parse(path: Any, argv: Any, env: Mapping[str, str], *_: Any, **__: Any) -> Spawn:
        decoded = tuple(os.fsdecode(arg) for arg in argv) or (os.fsdecode(path),)
        return Spawn(args=decoded, shell=False, executable=os.fsdecode(path), env=env, entry=entry)
    return parse


def _fork(*_: Any, **__: Any) -> Fork:
    return Fork()


def _exec(path: Any, args: Any, *_: Any, **__: Any) -> Exec:
    return Exec(path if isinstance(path, int) else os.fsdecode(path), tuple(os.fsdecode(arg) for arg in args))


def _direct_fork_exec(args: Any, executable_list: Any, *_: Any, **__: Any) -> ForkExec:
    return ForkExec(
        tuple(os.fsdecode(arg) for arg in args or ()), tuple(os.fsdecode(executable) for executable in executable_list),
    )


def _connect(sock: socket.socket, address: Any) -> Connect:
    return Connect(sock.family, address)


def _bound(sock: socket.socket, *_: Any, **__: Any) -> Bind | None:
    try:
        return Bind(sock.family, sock.getsockname())
    except OSError:
        return None


def _sleep(seconds: float, *_: Any, **__: Any) -> Sleep:
    return Sleep(seconds)


def _loop_sleep(seconds: float, *_: Any, **__: Any) -> Sleep:
    try:
        return Sleep(seconds, loop=asyncio.get_running_loop())
    except RuntimeError:
        return Sleep(seconds)


_RECURSIVE_WILDCARD = '**'


def _literal_root(pattern: RawPath) -> str:
    """The directory a glob *pattern* searches: its components before the first wildcard."""
    components = os.fsdecode(pattern).split(os.sep)[:-1]
    literal = itertools.takewhile(lambda component: not glob.has_magic(component), components)
    return os.sep.join(literal) or os.curdir


def _os_walk(top: RawPath, *_: Any, **__: Any) -> Walk:
    return Walk(os.fsdecode(top))


def _path_walk(self: pathlib.Path, *_: Any, **__: Any) -> Walk:
    return Walk(str(self))


def _path_rglob(self: pathlib.Path, pattern: RawPath, *_: Any, **__: Any) -> Walk:
    return Walk(os.path.join(self, _literal_root(pattern)))


def _path_glob(self: pathlib.Path, pattern: RawPath, *_: Any, **__: Any) -> Walk | None:
    """Only a ``**`` pattern walks; any other lists one directory."""
    if _RECURSIVE_WILDCARD not in os.fsdecode(pattern):
        return None
    return _path_rglob(self, pattern)


def _glob(pathname: RawPath, *_: Any, root_dir: RawPath | None = None, recursive: bool = False, **__: Any) -> Walk | None:
    if not (recursive and _RECURSIVE_WILDCARD in os.fsdecode(pathname)):
        return None
    root = _literal_root(pathname)
    return Walk(root if root_dir is None else os.path.join(os.fsdecode(root_dir), root))


def _mode_reads(mode: object) -> bool:
    return isinstance(mode, str) and ('r' in mode or '+' in mode)


def _flags_read(flags: int) -> bool:
    if flags & os.O_ACCMODE == os.O_WRONLY:
        return False
    return not flags & (os.O_TRUNC | getattr(os, 'O_DIRECTORY', 0))


def _dir_fd_path(dir_fd: int | None) -> str | None:
    if dir_fd is None:
        return None
    try:
        return os.readlink(f'/proc/self/fd/{dir_fd}')
    except OSError:
        return None


def _open(file: Any, mode: Any = 'r', *_: Any, **__: Any) -> Read | None:
    return Read(file) if _mode_reads(mode) and not isinstance(file, int) else None


def _path_open(self: pathlib.Path, mode: Any = 'r', *_: Any, **__: Any) -> Read | None:
    return Read(self) if _mode_reads(mode) else None


def _os_open(path: Any, flags: int, *_: Any, dir_fd: int | None = None, **__: Any) -> Read | None:
    return Read(path, _dir_fd_path(dir_fd)) if _flags_read(flags) and not isinstance(path, int) else None


def _source_lines(filename: Any, *_: Any, **__: Any) -> SourceLines | None:
    return SourceLines(filename) if isinstance(filename, str) else None


def _listing(path: Any = None, *_: Any, **__: Any) -> Listing | None:
    if isinstance(path, int):
        return None
    return Listing('.' if path is None else path)


def _probe(path: Any, *_: Any, dir_fd: int | None = None, **__: Any) -> Probe | None:
    return Probe(path, _dir_fd_path(dir_fd)) if _is_path(path) else None


def _stat(path: Any, *_: Any, dir_fd: int | None = None, **__: Any) -> Stat | None:
    return Stat(path, _dir_fd_path(dir_fd)) if _is_path(path) else None


@dataclass(frozen=True)
class _EntryPoint:
    """One wrapped attribute: the kind of call it makes, how its arguments parse into one,
    and whether the call is delivered after the original returns rather than before it.
    *accepts* is the signature the arguments must bind to, when it is not *parse*'s own."""

    owner: object
    attribute: str
    kind: type
    parse: Parse
    after: bool = False
    accepts: inspect.Signature | None = field(default=None, compare=False)

    def binds(self, args: tuple[Any, ...], kwargs: Mapping[str, Any]) -> bool:
        try:
            (self.accepts or _signature(self.parse)).bind(*args, **kwargs)
        except TypeError:
            return False
        return True


_signature = functools.cache(inspect.signature)


#: Python 3.13's glob._StringGlobber binds os.scandir at class definition,
#: so pathlib's glob and rglob list through that attribute, not os's.
_GLOBBER: type = getattr(glob, '_StringGlobber', object)

#: Every entry point, wrapped once per process when a listener first asks for its kind.
#: asyncio's Unix subprocess transport spawns through subprocess.Popen, so the
#: Popen row covers it; asyncio.create_subprocess_* stay unwrapped because
#: orchestrator/tests/_spawn_seam_guard.py fails a test whose seam identity moves.
_ENTRY_POINTS: tuple[_EntryPoint, ...] = (
    _EntryPoint(subprocess.Popen, '_execute_child', Spawn, _popen_spawn, accepts=_EXECUTE_CHILD_SIGNATURE),
    _EntryPoint(os, 'system', Spawn, _system_spawn),
    _EntryPoint(os, 'posix_spawn', Spawn, _posix_spawn_of(SpawnEntry.POSIX_SPAWN)),
    _EntryPoint(os, 'posix_spawnp', Spawn, _posix_spawn_of(SpawnEntry.POSIX_SPAWNP)),
    _EntryPoint(os, 'fork', Fork, _fork),
    _EntryPoint(os, 'execv', Exec, _exec),
    _EntryPoint(os, 'execve', Exec, _exec),
    _EntryPoint(_posixsubprocess, 'fork_exec', ForkExec, _direct_fork_exec),
    _EntryPoint(socket.socket, 'connect', Connect, _connect),
    _EntryPoint(socket.socket, 'connect_ex', Connect, _connect),
    _EntryPoint(socket.socket, 'bind', Bind, _bound, after=True),
    _EntryPoint(time, 'sleep', Sleep, _sleep),
    _EntryPoint(asyncio, 'sleep', Sleep, _loop_sleep),
    _EntryPoint(asyncio.tasks, 'sleep', Sleep, _loop_sleep),
    _EntryPoint(os, 'walk', Walk, _os_walk),
    _EntryPoint(pathlib.Path, 'walk', Walk, _path_walk),
    _EntryPoint(pathlib.Path, 'glob', Walk, _path_glob),
    _EntryPoint(pathlib.Path, 'rglob', Walk, _path_rglob),
    _EntryPoint(glob, 'glob', Walk, _glob),
    _EntryPoint(glob, 'iglob', Walk, _glob),
    _EntryPoint(builtins, 'open', Read, _open),
    _EntryPoint(io, 'open', Read, _open),
    _EntryPoint(pathlib.Path, 'open', Read, _path_open),
    _EntryPoint(os, 'open', Read, _os_open),
    _EntryPoint(linecache, 'getlines', SourceLines, _source_lines),
    _EntryPoint(os, 'scandir', Listing, _listing),
    _EntryPoint(os, 'listdir', Listing, _listing),
    _EntryPoint(_GLOBBER, 'scandir', Listing, _listing),
    *(_EntryPoint(os.path, name, Probe, _probe) for name in (
        'exists', 'isfile', 'isdir', 'lexists', 'islink', 'getsize', 'getmtime', 'getatime', 'getctime',
    )),
    *(_EntryPoint(pathlib.Path, name, Probe, _probe) for name in ('exists', 'is_file', 'is_dir', 'stat')),
    _EntryPoint(os, 'access', Probe, _probe),
    _EntryPoint(os, 'stat', Stat, _stat),
    _EntryPoint(os, 'lstat', Stat, _stat),
)

#: The os capability sets a caller may test a function's identity against.
_OS_CAPABILITY_SETS: tuple[set[Callable[..., Any]], ...] = (
    os.supports_dir_fd, os.supports_fd, os.supports_follow_symlinks, os.supports_effective_ids,
)


class _ThreadDispatch(threading.local):
    """This thread's delivery state: whether it is parsing a call or running a
    listener, and the kinds whose originals it is running."""

    dispatching: bool = False
    running: frozenset[type] = frozenset()


_THREAD = _ThreadDispatch()


@dataclass(frozen=True, eq=False)
class _Registration:
    kinds: frozenset[type]
    listener: Listener


class _Registry:
    """The listeners by kind, republished whole on each change, so delivery reads it without a lock."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.registrations: tuple[_Registration, ...] = ()
        self.by_kind: Mapping[type, tuple[Listener, ...]] = MappingProxyType({})
        self.installed: set[_EntryPoint] = set()

    def publish(self, registrations: tuple[_Registration, ...]) -> None:
        by_kind: dict[type, tuple[Listener, ...]] = {}
        for registration in registrations:
            for kind in registration.kinds:
                by_kind[kind] = (*by_kind.get(kind, ()), registration.listener)
        self.registrations = registrations
        self.by_kind = MappingProxyType(by_kind)


_REGISTRY = _Registry()


#: Keyed by identity: equal code objects from two files stay two, and only the declared one is a wrapper.
_ENTRY_POINT_WRAPPERS: dict[int, CodeType] = {}

_Wrapper = TypeVar('_Wrapper', bound=Callable[..., Any])


def entry_point_wrapper(wrapper: _Wrapper) -> _Wrapper:
    """Declare *wrapper* a function that calls an intercepted entry point on its caller's behalf,
    as a test guard's wrapper does, so a frame running it is not where the call was made. The
    declaration is by code object: every closure of the same def is declared with it."""
    code = wrapper.__code__
    _ENTRY_POINT_WRAPPERS[id(code)] = code
    return wrapper


def is_entry_point_wrapper(code: CodeType) -> bool:
    return _ENTRY_POINT_WRAPPERS.get(id(code)) is code


def listen(kinds: Collection[type[Call]], listener: Listener) -> Callable[[], None]:
    """Deliver every call of *kinds* to *listener*, on every thread, until the returned stop is called."""
    registration = _Registration(frozenset(kinds), listener)
    with _REGISTRY.lock:
        for entry in _ENTRY_POINTS:
            if entry.kind in registration.kinds and entry not in _REGISTRY.installed:
                _install(entry)
                _REGISTRY.installed.add(entry)
        _REGISTRY.publish((*_REGISTRY.registrations, registration))

    def stop() -> None:
        with _REGISTRY.lock:
            _REGISTRY.publish(tuple(r for r in _REGISTRY.registrations if r is not registration))
    return stop


@contextlib.contextmanager
def listening(kinds: Collection[type[Call]], listener: Listener) -> Iterator[None]:
    stop = listen(kinds, listener)
    try:
        yield
    finally:
        stop()


def _install(entry: _EntryPoint) -> None:
    """Wrap *entry* for good; the wrapper joins each os capability set its original is in."""
    raw = vars(entry.owner).get(entry.attribute) if isinstance(entry.owner, type) else None
    if isinstance(raw, staticmethod):
        setattr(entry.owner, entry.attribute, staticmethod(_wrapped(raw.__func__, entry)))
        return
    original = getattr(entry.owner, entry.attribute, None)
    if original is None:
        return
    wrapper = _wrapped(original, entry)
    for capabilities in _OS_CAPABILITY_SETS:
        if original in capabilities:
            capabilities.add(wrapper)
    setattr(entry.owner, entry.attribute, wrapper)


def _wrapped(original: Callable[..., Any], entry: _EntryPoint) -> Callable[..., Any]:
    kind = entry.kind
    if inspect.iscoroutinefunction(original):
        @entry_point_wrapper
        @functools.wraps(original)
        async def delivering_coroutine(*args: Any, **kwargs: Any) -> Any:
            listeners = _REGISTRY.by_kind.get(kind)
            if listeners and not _THREAD.dispatching and kind not in _THREAD.running:
                _deliver(entry, listeners, args, kwargs, sys._getframe(1))
            return await original(*args, **kwargs)
        return delivering_coroutine

    @entry_point_wrapper
    @functools.wraps(original)
    def delivering(*args: Any, **kwargs: Any) -> Any:
        listeners = _REGISTRY.by_kind.get(kind)
        running = _THREAD.running
        if not listeners or _THREAD.dispatching or kind in running:
            return original(*args, **kwargs)
        frame = sys._getframe(1)
        if not entry.after:
            _deliver(entry, listeners, args, kwargs, frame)
        _THREAD.running = running | {kind}
        try:
            result = original(*args, **kwargs)
        finally:
            _THREAD.running = running
        if entry.after:
            _deliver(entry, listeners, args, kwargs, frame)
        return result
    return delivering


def _deliver(
    entry: _EntryPoint, listeners: tuple[Listener, ...], args: tuple[Any, ...], kwargs: Mapping[str, Any],
    frame: FrameType | None,
) -> None:
    """Parse the call and hand it to every listener with this thread marked dispatching,
    then raise the first listener's exception. Arguments that do not bind to the entry
    point's signature are left for the original to refuse; any other parser failure
    propagates, so a parser defect is never a silently unobserved call."""
    _THREAD.dispatching = True
    try:
        try:
            call = entry.parse(*args, **kwargs)
        except TypeError:
            if entry.binds(args, kwargs):
                raise
            return
        if call is None:
            return
        refusal: BaseException | None = None
        for listener in listeners:
            try:
                listener(call, frame)
            except BaseException as exc:
                if refusal is None:
                    refusal = exc
        if refusal is not None:
            raise refusal
    finally:
        _THREAD.dispatching = False
