"""The child tracer: every child process an observed test, wider fixture or module load starts runs
under ``strace`` behind a small preloaded shim, A7.2 "Child processes" of
plans/verify-result-cache-prd-a7-per-test.md (leaf O5).

This module is the one reader of the tracer's output: :func:`parse_trace` turns strace's text into
df_access_classes values, each with the program its process last executed. A line it cannot read
whole is kept as unparsed, never guessed into an access.
"""
from __future__ import annotations

import ipaddress
import posixpath
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import PurePosixPath
from types import MappingProxyType

from df_access_classes import Access, Connection, PathAccess, PathAccessKind, UnixSocket

#: Calls that probe a path, by the index of their directory-descriptor argument (None: no such
#: argument, the path comes first; otherwise the path follows it).
_PROBE_CALLS: Mapping[str, int | None] = MappingProxyType({
    'stat': None, 'lstat': None, 'access': None, 'readlink': None, 'statfs': None, 'chdir': None,
    'getxattr': None, 'lgetxattr': None, 'listxattr': None, 'llistxattr': None,
    'newfstatat': 0, 'fstatat64': 0, 'statx': 0, 'faccessat': 0, 'faccessat2': 0, 'readlinkat': 0,
})
#: Calls that open a path; their flags follow the path (openat2's are inside its how argument).
_OPEN_CALLS: Mapping[str, int | None] = MappingProxyType({'open': None, 'openat': 0, 'openat2': 0})
#: Calls that execute a path: a read of the program when they succeed, a probe when they fail.
_EXEC_CALLS: Mapping[str, int | None] = MappingProxyType({'execve': None, 'execveat': 0})
_LISTING_CALLS = frozenset({'getdents64', 'getdents'})
_CLONE_CALLS = frozenset({'clone', 'clone3', 'fork', 'vfork'})
_SOCKET_CALLS = frozenset({'connect', 'bind'})
_READ_CALLS = frozenset({
    *_PROBE_CALLS, *_OPEN_CALLS, *_EXEC_CALLS, *_LISTING_CALLS, *_SOCKET_CALLS, *_CLONE_CALLS, 'fchdir',
})

#: An open with any of these flags writes rather than reads; with any of the next it only probes.
_WRITING_FLAGS = frozenset({'O_WRONLY', 'O_TRUNC'})
_PROBING_FLAGS = frozenset({'O_DIRECTORY', 'O_PATH'})
#: The errors that say nothing is at the path; any other failure found something there.
_MISSING_ERRORS = frozenset({'ENOENT', 'ENOTDIR'})

_LINE = re.compile(r'(\d+) (.*)')
_RESUMED = re.compile(r'<\.\.\. ([a-z0-9_]+) resumed>(.*)')
_UNFINISHED = ' <unfinished ...>'
_RESULT = re.compile(r'\s*= (-?\d+|\?|0x[0-9a-f]+)(?:<[^>]*>)?(?:\s+([A-Z][A-Z0-9_]*)(?: \(.*\))?)?\s*')
_ESCAPE = re.compile(r'\\(x[0-9a-fA-F]{2}|[0-7]{1,3}|[\\"ntrvf])')
_SIMPLE_ESCAPES = MappingProxyType({'\\': 0x5C, '"': 0x22, 'n': 0x0A, 't': 0x09, 'r': 0x0D, 'v': 0x0B, 'f': 0x0C})
_DESCRIPTOR = re.compile(r'(AT_FDCWD|-?\d+)(?:<(.*)>)?')
_FAMILY = re.compile(r'sa_family=(AF_[A-Z0-9]+)')
_INET_PORT = re.compile(r'sin6?_port=htons\((\d+)\)')
_INET_HOST = re.compile(r'(?:inet_addr\(|inet_pton\(AF_INET6, )"([^"]*)"')
_UNIX_PATH = re.compile(r'sun_path=(@?)("(?:[^"\\]|\\.)*"(?:\.\.\.)?)')
_OPEN_HOW_FLAGS = re.compile(r'flags=([A-Z0-9_|]+)')


@dataclass(frozen=True)
class ParsedTrace:
    """What one trace file says: each access once, with the program its process last executed,
    in first-seen order; the inet ports the tree bound; every pid seen and those that ended; and
    each line that could not be read whole."""

    accesses: tuple[tuple[Access, str | None], ...]
    bound_ports: frozenset[int]
    pids: frozenset[int]
    ended: frozenset[int]
    unparsed: tuple[str, ...]


class _Unreadable(ValueError):
    """A line this parser will not guess at."""


@dataclass(frozen=True)
class _Call:
    """One complete system call of one pid: its arguments split at top-level commas, its result
    and its error name, and the line it came from (joined, for a resumed call)."""

    pid: int
    name: str
    args: tuple[str, ...]
    result: str
    error: str | None
    line: str

    @property
    def succeeded(self) -> bool:
        return self.error is None and self.result != '-1'

    @property
    def found(self) -> bool:
        return self.error not in _MISSING_ERRORS


@dataclass
class _Process:
    """What the parser knows of one pid as it reads: its working directory and its program."""

    cwd: PurePosixPath | None
    program: str | None


@dataclass
class _Reading:
    """The parser's running state over one trace."""

    root: int | None
    root_cwd: PurePosixPath
    parents: Mapping[int, int]
    processes: dict[int, _Process]
    accesses: dict[tuple[Access, str | None], None]
    bound_ports: set[int]
    unparsed: list[str]

    def process(self, pid: int) -> _Process:
        """A pid's state, made on first sight: the trace's first pid starts in the root directory,
        a cloned pid where its parent is now (a clone starts in its parent's directory, running
        its parent's program), any other with neither known."""
        known = self.processes.get(pid)
        if known is not None:
            return known
        parent = self.processes.get(self.parents.get(pid, -1))
        if pid == self.root:
            known = _Process(self.root_cwd, None)
        elif parent is not None:
            known = _Process(parent.cwd, parent.program)
        else:
            known = _Process(None, None)
        self.processes[pid] = known
        return known

    def add(self, access: Access, program: str | None) -> None:
        self.accesses.setdefault((access, program), None)


def parse_trace(data: bytes, root_cwd: PurePosixPath) -> ParsedTrace:
    """Reads one strace output file of the tracer's option set; *root_cwd* is the directory the
    traced child started in."""
    pids: set[int] = set()
    ended: set[int] = set()
    unparsed: list[str] = []
    joined = list(_joined(data.decode('utf-8', 'backslashreplace').splitlines(), pids, ended, unparsed))
    calls: list[_Call] = []
    for pid, text, line in joined:
        if _name_of(text) not in _READ_CALLS:
            continue
        try:
            calls.append(_call(pid, text, line))
        except _Unreadable:
            unparsed.append(line)
    root = joined[0][0] if joined else None
    reading = _Reading(root, root_cwd, _parents(calls), {}, {}, set(), unparsed)
    for call in calls:
        try:
            _read(reading, call)
        except (ValueError, IndexError):
            unparsed.append(call.line)
    return ParsedTrace(
        tuple(reading.accesses), frozenset(reading.bound_ports), frozenset(pids), frozenset(ended), tuple(unparsed),
    )


def _joined(lines: list[str], pids: set[int], ended: set[int], unparsed: list[str]) -> Iterator[tuple[int, str, str]]:
    """Each complete call as (pid, call text, line), an unfinished call joined to its
    resumption; exit and kill lines end their pid, signal lines are skipped."""
    pending: dict[tuple[int, str], str] = {}
    for line in lines:
        matched = _LINE.fullmatch(line)
        if matched is None:
            if line.strip():
                unparsed.append(line)
            continue
        pid, rest = int(matched.group(1)), matched.group(2)
        pids.add(pid)
        if rest.startswith('+++ '):
            if rest.startswith(('+++ exited with ', '+++ killed by ')):
                ended.add(pid)
            continue
        if rest.startswith('--- '):
            continue
        if rest.endswith(_UNFINISHED):
            pending[(pid, _name_of(rest))] = rest[:-len(_UNFINISHED)]
            continue
        resumed = _RESUMED.fullmatch(rest)
        if resumed is not None:
            head = pending.pop((pid, resumed.group(1)), None)
            if head is None:
                unparsed.append(line)
                continue
            rest = head + resumed.group(2)
            line = f'{pid} {rest}'
        yield pid, rest, line


def _name_of(text: str) -> str:
    return text.partition('(')[0]


def _call(pid: int, text: str, line: str) -> _Call:
    name, _, rest = text.partition('(')
    args, tail = _split_arguments(rest)
    result = _RESULT.fullmatch(tail)
    if result is None:
        raise _Unreadable(f'no result in {tail!r}')
    return _Call(pid, name, args, result.group(1), result.group(2), line)


def _split_arguments(rest: str) -> tuple[tuple[str, ...], str]:
    """The top-level arguments of a call whose opening parenthesis has been read, and what
    follows its closing one. Quoted strings, brackets and -y's <...> decorations nest."""
    args: list[str] = []
    depth, start, index = 0, 0, 0
    while index < len(rest):
        char = rest[index]
        if char == '"':
            index = _string_end(rest, index)
        elif char == '<':
            index = _decoration_end(rest, index)
        elif char in '([{':
            depth += 1
        elif char in ')]}':
            if depth == 0:
                args.append(rest[start:index].strip())
                return (() if args == [''] else tuple(args)), rest[index + 1:]
            depth -= 1
        elif char == ',' and depth == 0:
            args.append(rest[start:index].strip())
            start = index + 1
        index += 1
    raise _Unreadable('no closing parenthesis')


def _string_end(text: str, start: int) -> int:
    index = start + 1
    while index < len(text):
        if text[index] == '\\':
            index += 2
            continue
        if text[index] == '"':
            return index
        index += 1
    raise _Unreadable('an unterminated string')


def _decoration_end(text: str, start: int) -> int:
    end = text.find('>', start)
    if end < 0:
        raise _Unreadable('an unterminated decoration')
    return end


def _parents(calls: list[_Call]) -> Mapping[int, int]:
    """Each cloned pid's parent, from every successful clone in the trace: a clone's child often
    makes calls before its parent's clone returns."""
    return {
        int(call.result): call.pid
        for call in calls
        if call.name in _CLONE_CALLS and call.result.isdigit() and int(call.result) > 0
    }


def _read(reading: _Reading, call: _Call) -> None:
    process = reading.process(call.pid)
    if call.name in _OPEN_CALLS:
        _read_open(reading, process, call)
    elif call.name in _PROBE_CALLS:
        _read_probe(reading, process, call)
    elif call.name in _EXEC_CALLS:
        _read_exec(reading, process, call)
    elif call.name in _LISTING_CALLS:
        reading.add(PathAccess(_descriptor_path(call.args[0]), PathAccessKind.LISTING, True), process.program)
    elif call.name == 'fchdir':
        if call.succeeded:
            process.cwd = _descriptor_path(call.args[0])
    elif call.name == 'connect':
        reading.add(_connected(call.args[1], process), process.program)
    elif call.name == 'bind':
        reading.bound_ports.update(_bound_port(call.args[1]))


def _read_open(reading: _Reading, process: _Process, call: _Call) -> None:
    descriptor = _OPEN_CALLS[call.name]
    path_index = 0 if descriptor is None else descriptor + 1
    flags = _open_flags(call.name, call.args[path_index + 1])
    if flags & _WRITING_FLAGS:
        return
    kind = PathAccessKind.PROBE if flags & _PROBING_FLAGS else PathAccessKind.READ
    path = _path_argument(call, process, descriptor)
    if path is not None:
        reading.add(PathAccess(path, kind, call.found), process.program)


def _open_flags(name: str, argument: str) -> frozenset[str]:
    if name == 'openat2':
        matched = _OPEN_HOW_FLAGS.search(argument)
        if matched is None:
            raise _Unreadable(f'no flags in {argument!r}')
        argument = matched.group(1)
    return frozenset(argument.split('|'))


def _read_probe(reading: _Reading, process: _Process, call: _Call) -> None:
    path = _path_argument(call, process, _PROBE_CALLS[call.name])
    if path is None:
        return
    reading.add(PathAccess(path, PathAccessKind.PROBE, call.found), process.program)
    if call.name == 'chdir' and call.succeeded:
        process.cwd = path


def _read_exec(reading: _Reading, process: _Process, call: _Call) -> None:
    path = _path_argument(call, process, _EXEC_CALLS[call.name])
    if path is None:
        return
    kind = PathAccessKind.READ if call.succeeded else PathAccessKind.PROBE
    reading.add(PathAccess(path, kind, call.found), process.program)
    if call.succeeded:
        process.program = str(path)


def _path_argument(call: _Call, process: _Process, descriptor: int | None) -> PurePosixPath | None:
    """The absolute path a call names, anchored at its directory descriptor or the pid's
    working directory; None for an empty path (a call on the descriptor itself). An AT_FDCWD
    decoration also tells the pid's working directory."""
    path = _decoded_string(call.args[0 if descriptor is None else descriptor + 1])
    base = process.cwd
    if descriptor is not None:
        base = _descriptor_base(call.args[descriptor], process)
    if not path:
        return None
    return _absolute(path, base)


def _descriptor_base(argument: str, process: _Process) -> PurePosixPath | None:
    matched = _DESCRIPTOR.fullmatch(argument)
    if matched is None:
        raise _Unreadable(f'not a directory descriptor: {argument!r}')
    decoration = matched.group(2)
    if decoration is None:
        return process.cwd if matched.group(1) == 'AT_FDCWD' else None
    base = PurePosixPath(_unescaped(decoration))
    if matched.group(1) == 'AT_FDCWD':
        process.cwd = base
    return base


def _descriptor_path(argument: str) -> PurePosixPath:
    matched = _DESCRIPTOR.fullmatch(argument)
    if matched is None or matched.group(2) is None:
        raise _Unreadable(f'a descriptor without its path: {argument!r}')
    return _absolute(_unescaped(matched.group(2)), None)


def _absolute(path: str, base: PurePosixPath | None) -> PurePosixPath:
    if not path.startswith('/'):
        if base is None:
            raise _Unreadable(f'a relative path {path!r} with no known directory')
        path = posixpath.join(str(base), path)
    return PurePosixPath(posixpath.normpath(path))


def _decoded_string(token: str) -> str:
    """A strace string argument decoded; a truncated one (``"..."...``) or one that is not
    UTF-8 is refused."""
    if token.endswith('"...'):
        raise _Unreadable('a truncated string')
    if len(token) < 2 or not (token.startswith('"') and token.endswith('"')):
        raise _Unreadable(f'not a string: {token!r}')
    return _unescaped(token[1:-1])


def _unescaped(text: str) -> str:
    raw = bytearray()
    position = 0
    for escape in _ESCAPE.finditer(text):
        raw += text[position:escape.start()].encode('utf-8')
        raw.append(_escaped_byte(escape.group(1)))
        position = escape.end()
    rest = text[position:]
    if '\\' in rest:
        raise _Unreadable(f'an unknown escape in {text!r}')
    raw += rest.encode('utf-8')
    try:
        return raw.decode('utf-8')
    except UnicodeDecodeError as exc:
        raise _Unreadable(f'not UTF-8: {exc}') from None


def _escaped_byte(escape: str) -> int:
    if escape[0] == 'x':
        return int(escape[1:], 16)
    if escape[0].isdigit():
        return int(escape, 8) & 0xFF
    return _SIMPLE_ESCAPES[escape]


def _connected(address: str, process: _Process) -> Access:
    family = _FAMILY.search(address)
    match None if family is None else family.group(1):
        case 'AF_INET' | 'AF_INET6':
            return Connection(_inet_host(address), _inet_port(address))
        case 'AF_UNIX':
            return _unix_socket(address, process)
        case other:
            raise _Unreadable(f'address family {other} is neither internet nor unix')


def _inet_host(address: str) -> str:
    host = _INET_HOST.search(address)
    if host is None:
        raise _Unreadable(f'no host in {address!r}')
    try:
        mapped = getattr(ipaddress.ip_address(host.group(1)), 'ipv4_mapped', None)
    except ValueError:
        raise _Unreadable(f'not an address: {host.group(1)!r}') from None
    return host.group(1) if mapped is None else str(mapped)


def _inet_port(address: str) -> int:
    port = _INET_PORT.search(address)
    if port is None:
        raise _Unreadable(f'no port in {address!r}')
    return int(port.group(1))


def _unix_socket(address: str, process: _Process) -> UnixSocket:
    path = _UNIX_PATH.search(address)
    if path is None or path.group(1) == '@':
        return UnixSocket(None)
    name = _decoded_string(path.group(2))
    return UnixSocket(_absolute(name, process.cwd) if name else None)


def _bound_port(address: str) -> frozenset[int]:
    """The inet port a bind names; port 0 asks the kernel for one strace does not show."""
    family = _FAMILY.search(address)
    if family is None or family.group(1) not in ('AF_INET', 'AF_INET6'):
        return frozenset()
    port = _inet_port(address)
    return frozenset({port}) if port else frozenset()
