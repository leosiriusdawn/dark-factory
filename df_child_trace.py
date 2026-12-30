"""The child tracer: every child process an observed test, wider fixture or module load starts runs
under ``strace`` behind a small preloaded shim, A7.2 "Child processes" of
plans/verify-result-cache-prd-a7-per-test.md (leaf O5).

One process-wide hook at ``subprocess._fork_exec`` (:func:`install`) rewrites a claimed child's
argument vector so the child runs under strace; the test's view of its child is unchanged. This
module is the one reader of the tracer's output: :func:`read_given` turns strace's text into each
access as the program gave its path, with the program its process last executed, and
:func:`parse_trace` is A7's projection of it into df_access_classes values, every path normalized
by text. A line it cannot read whole is kept as unparsed, never guessed into an access. :func:`build_shim` compiles the shim
(df_child_trace_shim.c beside this file) through :func:`compile_c`, also as ``python df_child_trace.py
--build-shim DIR``; :func:`probe_tracer` proves a built shim, strace and ptrace work together, and
:func:`resolve` adds that the hook has its place, before any child is wrapped. :func:`strace_command`
is the one builder of strace's command line, for A7's hook and for A8's test units, whose C client
fills in :func:`strace_template`'s sentinels.
"""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import io
import ipaddress
import itertools
import os
import posix
import posixpath
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path, PurePosixPath
from types import FrameType, MappingProxyType
from typing import Any

from df_access_classes import Access, Connection, PathAccess, PathAccessKind, UnixSocket
from df_observation_file import ChildTrace

STRACE = Path('/usr/bin/strace')
#: What strace is asked for: follow every descendant, with the tracer a detached grandchild (-DD) so
#: the child keeps its pid, parent, group and session; decorate descriptors with paths (-y); escape
#: every non-ASCII string (-x); print a whole PATH_MAX path (-s 4096); trace what is an access.
STRACE_OPTIONS = (
    '-DD', '-f', '--seccomp-bpf', '-q', '-y', '-x', '-s', '4096',
    '-e', 'trace=%file,%process,chdir,fchdir,connect,bind,getdents64',
)
#: The variable naming the lock the shim holds in the tracer for its whole life; strace's env only.
LOCK_ENV = 'DF_CHILD_TRACE_LOCK'
#: The variable naming the file the shim reports its tracer's own CPU time to; strace's env only.
CPU_ENV = 'DF_CHILD_TRACE_CPU'
#: strace_template's whole-token sentinels: the trace file, the -E that restores the traced
#: program's LD_PRELOAD, the lock, the CPU report and the command (which stands for all its tokens).
TRACE_TOKEN = '<trace>'
PRELOAD_TOKEN = '<preload>'
LOCK_TOKEN = '<lock>'
CPU_TOKEN = '<cpu>'
COMMAND_TOKEN = '<command>'
_ARGV0_TOKEN = '<argv0>'
SHIM_SOURCE = Path(__file__).with_name('df_child_trace_shim.c')
_COMPILERS = ('cc', 'gcc')
_SHIM_FLAGS = ('-shared', '-fPIC', '-O2')
_SHIM_LIBRARIES = ('-ldl',)
_PROBE_TARGET = '/bin/true'
_PROBE_TIMEOUT_SECONDS = 60
#: The variable the shim is preloaded through; PRELOAD_TOKEN restores the test's own value of it.
PRELOAD_ENV = 'LD_PRELOAD'
#: The subprocess module's spawn below Popen, which the hook replaces, and its posix_spawn switch,
#: forced off while hooked so every Popen child reaches the hook.
_FORK_EXEC = '_fork_exec'
_USE_POSIX_SPAWN = '_USE_POSIX_SPAWN'
NO_CANDIDATE = 'no executable candidate resolved for the tracer'
#: What the kernel reads of a program to choose its loader (BINPRM_BUF_SIZE), the mark of an ELF
#: program, and how many interpreters of a #! script may themselves be scripts (execve(2)).
_EXEC_HEADER_BYTES = 256
_ELF_MAGIC = b'\x7fELF'
_SCRIPT_INTERPRETER_LIMIT = 4
_INTERPRETER_END = re.compile(rb'[ \t\0]')
#: How long one freeze waits, in all, for its children's tracers to finish: three times the longest
#: wait the tracing pilot saw between a child's exit and its tracer releasing the lock.
FINAL_WAIT_SECONDS = 1.0
_POLL_SECONDS = 0.005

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
#: An open with any of these flags may change what is at its path, so it is handed back whole as
#: another call; one without a writing flag is a read as well.
_MODIFYING_FLAGS = frozenset({'O_WRONLY', 'O_RDWR', 'O_TRUNC', 'O_CREAT'})
#: The errors that say nothing is at the path; any other failure found something there.
_MISSING_ERRORS = frozenset({'ENOENT', 'ENOTDIR'})

#: How many distinct calls stay read: many times those of one test, at about 1 KB each.
_KEPT_CALLS = 16384
_LINE = re.compile(r'(\d+) (.*)')
_RESUMED_START = '<... '
_RESUMED = re.compile(r'<\.\.\. ([a-z0-9_]+) resumed>(.*)')
_PID_CHANGED_END = ' ...>'
_PID_CHANGED = re.compile(r'(.*) <pid changed to (\d+) \.\.\.>')
#: What splits a call's arguments, or hides what would: a whole string, a whole -y decoration, a
#: bracket or a comma; a lone quote or angle bracket is one nothing ends.
_ARGUMENT_MARK = re.compile(r'"[^"\\]*(?:\\.[^"\\]*)*"|<[^>]*>|[()\[\]{},"<]', re.DOTALL)
_SUPERSEDED = re.compile(r'\+\+\+ superseded by execve in pid (\d+) \+\+\+')
_UNFINISHED = ' <unfinished ...>'
_RESULT = re.compile(r'\s*= (-?\d+|\?|0x[0-9a-f]+)(?:<([^>]*)>)?(?:\s+([A-Z][A-Z0-9_]*)(?: \(.*\))?)?\s*')
_ESCAPE = re.compile(r'\\(x[0-9a-fA-F]{2}|[0-7]{1,3}|[\\"ntrvf])')
_SIMPLE_ESCAPES = MappingProxyType({'\\': 0x5C, '"': 0x22, 'n': 0x0A, 't': 0x09, 'r': 0x0D, 'v': 0x0B, 'f': 0x0C})
_AT_FDCWD = 'AT_FDCWD'
_DESCRIPTOR = re.compile(r'(AT_FDCWD|-?\d+)(?:<(.*)>)?')
_FAMILY = re.compile(r'sa_family=(AF_[A-Z0-9]+)')
_CPU_LINE = re.compile(rb'\d+ (\d+\.\d+) (\d+\.\d+)')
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
class CallText:
    """One complete system call as its text says it: its arguments split at top-level commas, its
    result, the -y decoration of its result (still escaped) and its error name."""

    name: str
    args: tuple[str, ...]
    result: str
    decoration: str | None
    error: str | None

    @property
    def succeeded(self) -> bool:
        return self.error is None and self.result != '-1'

    @property
    def found(self) -> bool:
        return self.error not in _MISSING_ERRORS

    def result_path(self) -> str | None:
        """The path the kernel names for the descriptor this call returned, as its result's
        decoration shows it; None when there is none, or it is not a path."""
        if self.decoration is None or not self.succeeded:
            return None
        try:
            path = _unescaped(self.decoration)
        except _Unreadable:
            return None
        return path if path.startswith('/') else None


@dataclass(frozen=True)
class Call(CallText):
    """A system call, the pid that made it, and the line it came from (joined, for a resumed call)."""

    pid: int
    line: str


@dataclass(frozen=True)
class GivenAccess:
    """One access of a path as the program gave it, joined to its base without normalizing: the
    directory descriptor's or AT_FDCWD's decoration, else the pid's working directory as its chdir
    gave it. *resolved* is the kernel's own path for it when the trace shows one (a successful
    open's result, a descriptor's decoration); *error* is the failed call's error name."""

    given: str
    kind: PathAccessKind
    found: bool
    resolved: str | None
    error: str | None
    program: str | None


@dataclass(frozen=True)
class GivenSocket:
    """A unix socket address: its path as the program gave it, None for an abstract or unnamed one."""

    given: str | None


@dataclass(frozen=True)
class GivenConnection:
    """One connect, to an internet peer or a unix socket, whether it succeeded and its error name."""

    peer: Connection | GivenSocket
    succeeded: bool
    error: str | None
    program: str | None


@dataclass(frozen=True)
class TracedCall:
    """A call this reader hands back whole: the call, its pid's working directory as given (None:
    not known) and the program its pid last executed, both as they were when it was made."""

    call: Call
    cwd: str | None
    program: str | None


@dataclass(frozen=True)
class GivenTrace:
    """What one trace file says, each path as given: each access and each connection once, with
    the program its process last executed, in first-seen order; the calls handed back whole (the
    opens that may change their path, each bind of a unix socket to a path, and the calls named in
    read_given's *also*); the inet ports
    the tree bound; every pid seen on a line of its own and those that ended; each line that could
    not be read whole; and each pid a successful clone in the trace returned."""

    accesses: tuple[GivenAccess, ...]
    connections: tuple[GivenConnection, ...]
    other_calls: tuple[TracedCall, ...]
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


@dataclass
class _Process:
    """What the parser knows of one pid as it reads: its working directory, as given, and its program."""

    cwd: str | None
    program: str | None


@dataclass
class _Reading:
    """The parser's running state over one trace."""

    root: int | None
    root_cwd: str
    parents: Mapping[int, int]
    processes: dict[int, _Process]
    items: dict[GivenAccess | GivenConnection, None]
    other_calls: list[TracedCall]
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

    def add(self, item: GivenAccess | GivenConnection) -> None:
        self.items.setdefault(item, None)


def read_given(data: bytes, root_cwd: PurePosixPath, *, also: frozenset[str] = frozenset()) -> GivenTrace:
    """Reads one strace output file, each path as the program gave it; *root_cwd* is the directory
    the traced tree started in, and *also* names further calls to parse and hand back whole. A
    call named neither here nor among the reads is not parsed, so it is never unparsed either."""
    reading, pids, ended = _read_all(data, root_cwd, also)
    return GivenTrace(
        tuple(item for item in reading.items if isinstance(item, GivenAccess)),
        tuple(item for item in reading.items if isinstance(item, GivenConnection)),
        tuple(reading.other_calls), frozenset(reading.bound_ports), pids, ended, tuple(reading.unparsed),
        frozenset(reading.parents),
    )


def parse_trace(data: bytes, root_cwd: PurePosixPath) -> ParsedTrace:
    """Reads one strace output file of the tracer's option set the A7 way: read_given's accesses
    and connections with every path normalized by text, in first-seen order, without the calls
    it hands back whole; *root_cwd* is the directory the traced child started in."""
    reading, pids, ended = _read_all(data, root_cwd, frozenset())
    accesses = dict.fromkeys(_normalized(item) for item in reading.items)
    return ParsedTrace(tuple(accesses), frozenset(reading.bound_ports), pids, ended, tuple(reading.unparsed))


def _read_all(
    data: bytes, root_cwd: PurePosixPath, also: frozenset[str],
) -> tuple[_Reading, frozenset[int], frozenset[int]]:
    pids: set[int] = set()
    ended: set[int] = set()
    unparsed: list[str] = []
    joined = list(_joined(data.decode('utf-8', 'backslashreplace').splitlines(), pids, ended, unparsed))
    parsed_calls = _READ_CALLS | also
    root = joined[0][0] if joined else None
    reading = _Reading(root, str(root_cwd), _parents(joined), {}, {}, [], set(), unparsed)
    for pid, text, line in joined:
        if _name_of(text) not in parsed_calls:
            continue
        process = reading.process(pid)
        try:
            said = _said(text, process.cwd, process.program)
        except (ValueError, IndexError):
            unparsed.append(line)
            continue
        if said.item is not None:
            reading.add(said.item)
        if said.bound_port is not None:
            reading.bound_ports.add(said.bound_port)
        if said.handed_back is not None:
            call = Call(**vars(said.handed_back), pid=pid, line=line)
            reading.other_calls.append(TracedCall(call, process.cwd, process.program))
        process.cwd, process.program = said.cwd, said.program
    return reading, frozenset(pids), frozenset(ended)


def _normalized(item: GivenAccess | GivenConnection) -> tuple[Access, str | None]:
    if isinstance(item, GivenAccess):
        return PathAccess(_plain(item.given), item.kind, item.found), item.program
    peer = item.peer
    if isinstance(peer, GivenSocket):
        return UnixSocket(None if peer.given is None else _plain(peer.given)), item.program
    return peer, item.program


def _plain(given: str) -> PurePosixPath:
    return PurePosixPath(posixpath.normpath(given))


def _joined(lines: list[str], pids: set[int], ended: set[int], unparsed: list[str]) -> Iterator[tuple[int, str, str]]:
    """Each complete call as (pid, call text, line), an unfinished call joined to its
    resumption. A thread's exec that changed its pid to its leader's is the leader's exec, and a
    successful one, since only a successful exec changes a pid; its resumption is dropped, as
    strace can print a bogus error there. Signal lines are skipped."""
    pending: dict[tuple[int, str], str] = {}
    superseding: set[tuple[int, str]] = set()
    for line in lines:
        matched = _LINE.fullmatch(line)
        if matched is None:
            if line.strip():
                unparsed.append(line)
            continue
        pid, rest = int(matched.group(1)), matched.group(2)
        pids.add(pid)
        if rest.startswith('+++ '):
            ended.update(_ending(pid, rest))
            continue
        if rest.startswith('--- '):
            continue
        changed = _PID_CHANGED.fullmatch(rest) if rest.endswith(_PID_CHANGED_END) else None
        if changed is not None:
            leader, call = int(changed.group(2)), changed.group(1)
            superseding.add((leader, _name_of(call)))
            yield leader, call + ') = 0', line
            continue
        if rest.endswith(_UNFINISHED):
            pending[(pid, _name_of(rest))] = rest[:-len(_UNFINISHED)]
            continue
        resumed = _RESUMED.fullmatch(rest) if rest.startswith(_RESUMED_START) else None
        if resumed is not None:
            if (pid, resumed.group(1)) in superseding:
                superseding.discard((pid, resumed.group(1)))
                continue
            head = pending.pop((pid, resumed.group(1)), None)
            if head is None:
                unparsed.append(line)
                continue
            rest = head + resumed.group(2)
            line = f'{pid} {rest}'
        yield pid, rest, line


def _ending(pid: int, event: str) -> tuple[int, ...]:
    """The pids a +++ line ends: its own pid on an exit or a kill, and on a thread's exec the
    thread whose pid its leader took over."""
    if event.startswith(('+++ exited with ', '+++ killed by ')):
        return (pid,)
    superseded = _SUPERSEDED.fullmatch(event)
    return () if superseded is None else (int(superseded.group(1)),)


def _name_of(text: str) -> str:
    return text.partition('(')[0]


def _call_text(text: str) -> CallText:
    name, _, rest = text.partition('(')
    args, tail = _split_arguments(rest)
    result = _RESULT.fullmatch(tail)
    if result is None:
        raise _Unreadable(f'no result in {tail!r}')
    return CallText(name, args, result.group(1), result.group(2), result.group(3))


def _split_arguments(rest: str) -> tuple[tuple[str, ...], str]:
    """The top-level arguments of a call whose opening parenthesis has been read, and what
    follows its closing one. Quoted strings, brackets and -y's <...> decorations nest."""
    args: list[str] = []
    depth, start = 0, 0
    for found in _ARGUMENT_MARK.finditer(rest):
        mark = found.group()
        if len(mark) > 1:
            continue
        if mark == ',':
            if depth == 0:
                args.append(rest[start:found.start()].strip())
                start = found.end()
        elif mark in '([{':
            depth += 1
        elif mark in ')]}':
            if depth == 0:
                args.append(rest[start:found.start()].strip())
                return (() if args == [''] else tuple(args)), rest[found.end():]
            depth -= 1
        else:
            raise _Unreadable('an unterminated string' if mark == '"' else 'an unterminated decoration')
    raise _Unreadable('no closing parenthesis')


def _parents(joined: Iterable[tuple[int, str, str]]) -> Mapping[int, int]:
    """Each cloned pid's parent, from every successful clone in the trace: a clone's child often
    makes calls before its parent's clone returns."""
    parents: dict[int, int] = {}
    for pid, text, _ in joined:
        if _name_of(text) not in _CLONE_CALLS:
            continue
        try:
            result = _call_text(text).result
        except _Unreadable:
            continue
        if result.isdigit() and int(result) > 0:
            parents[int(result)] = pid
    return parents


@dataclass(frozen=True)
class _Said:
    """What one call says of the process that made it: the access or connection it is, if any; the
    process's working directory and program after it; the inet port it bound, if any; and the call
    itself, when it is handed back whole."""

    item: GivenAccess | GivenConnection | None
    cwd: str | None
    program: str | None
    bound_port: int | None = None
    handed_back: CallText | None = None


@lru_cache(maxsize=_KEPT_CALLS)
def _said(text: str, cwd: str | None, program: str | None) -> _Said:
    """What the call *text* says when a process in *cwd* running *program* makes it: everything its
    reading rests on, so a call many tests make alike is read once. A ValueError or IndexError when
    it cannot be read whole."""
    call = _call_text(text)
    if call.name in _OPEN_CALLS:
        return _said_by_open(call, cwd, program)
    if call.name in _PROBE_CALLS:
        return _said_by_probe(call, cwd, program)
    if call.name in _EXEC_CALLS:
        return _said_by_exec(call, cwd, program)
    if call.name in _LISTING_CALLS:
        listed = _descriptor_path(call.args[0])
        return _Said(GivenAccess(listed, PathAccessKind.LISTING, True, listed, None, program), cwd, program)
    if call.name == 'fchdir':
        return _Said(None, _descriptor_path(call.args[0]) if call.succeeded else cwd, program)
    if call.name == 'connect':
        connected = GivenConnection(_connected(call.args[1], cwd), call.succeeded, call.error, program)
        return _Said(connected, cwd, program)
    if call.name == 'bind':
        names_a_path = _unix_path(call.args[1], cwd) is not None
        return _Said(None, cwd, program, _bound_port(call.args[1]), call if names_a_path else None)
    return _Said(None, cwd, program, handed_back=None if call.name in _CLONE_CALLS else call)


def _said_by_open(call: CallText, cwd: str | None, program: str | None) -> _Said:
    descriptor = _OPEN_CALLS[call.name]
    path_index = 0 if descriptor is None else descriptor + 1
    flags = _open_flags(call.name, call.args[path_index + 1])
    if flags & _WRITING_FLAGS:
        return _Said(None, cwd, program, handed_back=call)
    kind = PathAccessKind.PROBE if flags & _PROBING_FLAGS else PathAccessKind.READ
    path, cwd = _given_argument(call, cwd, descriptor, path_index)
    opened = None if path is None else GivenAccess(path, kind, call.found, call.result_path(), call.error, program)
    return _Said(opened, cwd, program, handed_back=call if flags & _MODIFYING_FLAGS else None)


def _open_flags(name: str, argument: str) -> frozenset[str]:
    if name == 'openat2':
        matched = _OPEN_HOW_FLAGS.search(argument)
        if matched is None:
            raise _Unreadable(f'no flags in {argument!r}')
        argument = matched.group(1)
    return frozenset(argument.split('|'))


def _said_by_probe(call: CallText, cwd: str | None, program: str | None) -> _Said:
    path, cwd = _path_argument(call, cwd, _PROBE_CALLS[call.name])
    if path is None:
        return _Said(None, cwd, program)
    probed = GivenAccess(path, PathAccessKind.PROBE, call.found, None, call.error, program)
    return _Said(probed, path if call.name == 'chdir' and call.succeeded else cwd, program)


def _said_by_exec(call: CallText, cwd: str | None, program: str | None) -> _Said:
    path, cwd = _path_argument(call, cwd, _EXEC_CALLS[call.name])
    if path is None:
        return _Said(None, cwd, program)
    kind = PathAccessKind.READ if call.succeeded else PathAccessKind.PROBE
    executed = GivenAccess(path, kind, call.found, None, call.error, program)
    return _Said(executed, cwd, posixpath.normpath(path) if call.succeeded else program)


def path_argument(traced: TracedCall, descriptor: int | None, path: int) -> str | None:
    """The absolute path, as given, that argument *path* of a handed-back call names, anchored at
    its directory-descriptor argument *descriptor*, or with None at its pid's working directory;
    None for an empty path. Raises ValueError for an argument this reader will not guess at."""
    return _given_argument(traced.call, traced.cwd, descriptor, path)[0]


def socket_path_argument(traced: TracedCall, index: int) -> str | None:
    """The absolute path, as given, that the socket address argument *index* of a handed-back
    call names, anchored at its pid's working directory; None for an address of another family,
    or an abstract or unnamed unix socket."""
    return _unix_path(traced.call.args[index], traced.cwd)


def descriptor_argument(traced: TracedCall, index: int) -> str:
    """The path the -y decoration of a handed-back call's descriptor argument *index* names;
    raises ValueError when it has none."""
    return _descriptor_path(traced.call.args[index])


def _path_argument(call: CallText, cwd: str | None, descriptor: int | None) -> tuple[str | None, str | None]:
    return _given_argument(call, cwd, descriptor, 0 if descriptor is None else descriptor + 1)


def _given_argument(
    call: CallText, cwd: str | None, descriptor: int | None, index: int,
) -> tuple[str | None, str | None]:
    """The absolute path a call's argument *index* names, as given, anchored at its directory
    descriptor or the pid's working directory *cwd*, None for an empty path (a call on the descriptor
    itself); and the pid's working directory, which an AT_FDCWD decoration also tells."""
    path = _decoded_string(call.args[index])
    base = cwd
    if descriptor is not None:
        base = _descriptor_base(call.args[descriptor], cwd)
        if call.args[descriptor].startswith(_AT_FDCWD):
            cwd = base
    return _joined_path(path, base) if path else None, cwd


def _descriptor_base(argument: str, cwd: str | None) -> str | None:
    """The directory a descriptor argument names; for an undecorated AT_FDCWD, *cwd*."""
    matched = _DESCRIPTOR.fullmatch(argument)
    if matched is None:
        raise _Unreadable(f'not a directory descriptor: {argument!r}')
    decoration = matched.group(2)
    if decoration is None:
        return cwd if matched.group(1) == _AT_FDCWD else None
    return _unescaped(decoration)


def _descriptor_path(argument: str) -> str:
    matched = _DESCRIPTOR.fullmatch(argument)
    if matched is None or matched.group(2) is None:
        raise _Unreadable(f'a descriptor without its path: {argument!r}')
    return _joined_path(_unescaped(matched.group(2)), None)


def _joined_path(path: str, base: str | None) -> str:
    """*path* anchored at *base* by text alone: '..' and '.' are kept as the program gave them."""
    if not path.startswith('/'):
        if base is None:
            raise _Unreadable(f'a relative path {path!r} with no known directory')
        path = posixpath.join(base, path)
    return path


def _decoded_string(token: str) -> str:
    """A strace string argument decoded; a truncated one (``"..."...``) or one that is not
    UTF-8 is refused."""
    if token.endswith('"...'):
        raise _Unreadable('a truncated string')
    if len(token) < 2 or not (token.startswith('"') and token.endswith('"')):
        raise _Unreadable(f'not a string: {token!r}')
    return _unescaped(token[1:-1])


def _unescaped(text: str) -> str:
    if '\\' not in text:
        return text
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


def _connected(address: str, cwd: str | None) -> Connection | GivenSocket:
    family = _FAMILY.search(address)
    match None if family is None else family.group(1):
        case 'AF_INET' | 'AF_INET6':
            return Connection(_inet_host(address), _inet_port(address))
        case 'AF_UNIX':
            return _unix_socket(address, cwd)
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


def _unix_socket(address: str, cwd: str | None) -> GivenSocket:
    path = _UNIX_PATH.search(address)
    if path is None or path.group(1) == '@':
        return GivenSocket(None)
    name = _decoded_string(path.group(2))
    return GivenSocket(_joined_path(name, cwd) if name else None)


def _unix_path(address: str, cwd: str | None) -> str | None:
    family = _FAMILY.search(address)
    if family is None or family.group(1) != 'AF_UNIX':
        return None
    return _unix_socket(address, cwd).given


def _bound_port(address: str) -> int | None:
    """The inet port a bind names, if any; port 0 asks the kernel for one strace does not show."""
    family = _FAMILY.search(address)
    if family is None or family.group(1) not in ('AF_INET', 'AF_INET6'):
        return None
    return _inet_port(address) or None


@dataclass(frozen=True)
class Tracer:
    """How a child is traced: the strace program and the built shim preloaded into it."""

    strace: Path
    shim: Path


@dataclass(frozen=True)
class NotTracing:
    """No tracer, and why: a claimed child is still handed over, untraced, with this reason."""

    reason: str


NOT_HOOKABLE = NotTracing("this interpreter's subprocess module has no _fork_exec to hook")


@dataclass(frozen=True)
class TracePaths:
    """Where one child's trace is written and the lock its tracer holds while it runs."""

    trace: Path
    lock: Path


@dataclass(frozen=True)
class StartedChild:
    """A child started under the tracer: its command, its trace, the directory it started in and
    the OLDPWD its environment carried."""

    command: tuple[str, ...]
    trace: TracePaths
    root_cwd: PurePosixPath
    oldpwd: PurePosixPath | None


@dataclass(frozen=True)
class UntracedChild:
    """A child started without the tracer, and why."""

    command: tuple[str, ...]
    reason: str


@dataclass(frozen=True)
class Unwrapped:
    """A spawn the wrapper leaves as it is, and why."""

    reason: str


Child = StartedChild | UntracedChild
Sink = Callable[[Child], None]
Claim = Callable[[FrameType | None], Sink | None]
_Arg = str | bytes | os.PathLike[str] | os.PathLike[bytes]


@dataclass(frozen=True)
class StraceTemplate:
    """strace's command line with whole-token sentinels where each run's values go: its argv
    tokens, and the variables (name, value) added to strace's environment."""

    argv: tuple[str, ...]
    env: tuple[tuple[str, str], ...]


def strace_template(tracer: Tracer, *, also_trace: Sequence[str], cpu_report: bool) -> StraceTemplate:
    """The command line strace_command builds, for a caller that fills in TRACE_TOKEN,
    PRELOAD_TOKEN, LOCK_TOKEN, CPU_TOKEN and COMMAND_TOKEN itself, each a whole token, and adds
    nothing of its own. It runs the command as given, with no --argv0."""
    return _strace_tokens(tracer, also_trace=also_trace, cpu_report=cpu_report, argv0=False)


def strace_command(
    tracer: Tracer, trace: TracePaths, command: Sequence[bytes], *, preload: bytes | None, argv0: bytes | None = None,
    also_trace: Sequence[str] = (), cpu_report: Path | None = None,
) -> tuple[list[bytes], dict[bytes, bytes]]:
    """The argv that runs *command* under strace, and the variables to add to strace's own
    environment. *preload* is the traced program's own LD_PRELOAD (None: unset), which reaches it
    through -E while the shim is strace's only; *also_trace* widens the traced set for this use;
    *cpu_report* names the file the shim reports the tracer's CPU to, a variable strace removes
    from the traced program's environment."""
    template = _strace_tokens(tracer, also_trace=also_trace, cpu_report=cpu_report is not None,
                              argv0=argv0 is not None)
    restore = PRELOAD_ENV.encode() if preload is None else PRELOAD_ENV.encode() + b'=' + preload
    tokens = {
        TRACE_TOKEN: [os.fsencode(trace.trace)], PRELOAD_TOKEN: [restore], _ARGV0_TOKEN: [argv0 or b''],
        COMMAND_TOKEN: list(command),
    }
    values = {LOCK_TOKEN: os.fsencode(trace.lock), CPU_TOKEN: os.fsencode(cpu_report or '')}
    argv = [filled for token in template.argv for filled in tokens.get(token, [os.fsencode(token)])]
    return argv, {os.fsencode(name): values.get(value, os.fsencode(value)) for name, value in template.env}


def _strace_tokens(tracer: Tracer, *, also_trace: Sequence[str], cpu_report: bool, argv0: bool) -> StraceTemplate:
    options = tuple(
        option + ''.join(f',{name}' for name in also_trace) if option.startswith('trace=') else option
        for option in STRACE_OPTIONS
    )
    cpu = ('-E', CPU_ENV) if cpu_report else ()
    named = ('--argv0', _ARGV0_TOKEN) if argv0 else ()
    argv = (
        str(tracer.strace), *options, '-o', TRACE_TOKEN, '-E', PRELOAD_TOKEN, '-E', LOCK_ENV, *cpu, *named,
        '--', COMMAND_TOKEN,
    )
    env = ((PRELOAD_ENV, str(tracer.shim)), (LOCK_ENV, LOCK_TOKEN), *(((CPU_ENV, CPU_TOKEN),) if cpu_report else ()))
    return StraceTemplate(argv, env)


def program_started(trace: Path) -> bool:
    """Whether the program strace was given started: the first line of *trace* is an exec that succeeded.
    One strace could not start leaves a failed exec or no line at all, and strace then exits 1, as a
    program that ran and failed may, so the exit status does not tell them apart."""
    try:
        with open(trace, 'rb') as handle:
            line = handle.readline().decode('utf-8', 'backslashreplace')
    except FileNotFoundError:
        return False
    matched = _LINE.fullmatch(line.removesuffix('\n'))
    if not line.endswith('\n') or matched is None or _name_of(matched.group(2)) not in _EXEC_CALLS:
        return False
    try:
        return _call_text(matched.group(2)).succeeded
    except _Unreadable:
        return False


def read_tracer_cpu(report: Path) -> float | None:
    """The user plus system seconds the shim reported for the tracer's processes, one line each;
    None when the report is absent, empty or not whole, as when a tracer was killed."""
    try:
        data = report.read_bytes()
    except FileNotFoundError:
        return None
    if not data.endswith(b'\n'):
        return None
    total = 0.0
    for line in data.splitlines():
        matched = _CPU_LINE.fullmatch(line)
        if matched is None:
            return None
        total += float(matched.group(1)) + float(matched.group(2))
    return total


def wrapped_spawn(
    args: Sequence[_Arg], executable_list: Sequence[bytes], cwd: _Arg | None, env_list: Sequence[bytes] | None,
    tracer: Tracer, trace: TracePaths,
) -> tuple[list[bytes], tuple[bytes, ...], list[bytes]] | Unwrapped:
    """The (args, executable_list, env_list) that run *args* under strace, or Unwrapped when the
    kernel is not known to exec the candidate of *executable_list* the child would run, so the
    spawn runs, or fails, as it would have. The child's own LD_PRELOAD and environment reach it
    through strace's -E; the shim and the lock are in strace's environment only."""
    executable = _resolved(executable_list, cwd)
    if isinstance(executable, Unwrapped):
        return executable
    env = list(env_list) if env_list is not None else [key + b'=' + value for key, value in os.environb.items()]
    wrapped, added = strace_command(
        tracer, trace, [executable, *(os.fsencode(arg) for arg in args[1:])],
        preload=_env_value(env, PRELOAD_ENV.encode()), argv0=os.fsencode(args[0]),
    )
    kept = [entry for entry in env if entry.partition(b'=')[0] not in added]
    return wrapped, (wrapped[0],), kept + [key + b'=' + value for key, value in added.items()]


def _resolved(executable_list: Sequence[bytes], cwd: _Arg | None) -> bytes | Unwrapped:
    """The candidate the child's exec would run, as CPython's child walks them in order: one the
    kernel will not exec is passed over, the first it runs is returned relative to the child's
    directory, written with ./ when bare so strace does no PATH search. One whose fate cannot be
    told leaves the spawn unwrapped at once, so the test sees exactly what it would have."""
    base = None if cwd is None else os.fsencode(cwd)
    for candidate in executable_list:
        path = os.fsencode(candidate)
        verdict = _exec_verdict(_anchored(path, base), base, 0)
        if isinstance(verdict, _Runs):
            return path if b'/' in path else b'./' + path
        if isinstance(verdict, _Unknown):
            return Unwrapped(f'cannot tell whether the kernel runs {os.fsdecode(path)}: {verdict.why}')
    return Unwrapped(NO_CANDIDATE)


@dataclass(frozen=True)
class _Runs:
    """The kernel execs this program."""


@dataclass(frozen=True)
class _Fails:
    """The kernel refuses to exec this program, so CPython's child moves on to the next candidate."""


@dataclass(frozen=True)
class _Unknown:
    """Whether the kernel execs this program cannot be told from here, and why."""

    why: str


_Verdict = _Runs | _Fails | _Unknown


def _anchored(path: bytes, base: bytes | None) -> bytes:
    return path if path.startswith(b'/') or base is None else os.path.join(base, path)


def _exec_verdict(path: bytes, base: bytes | None, scripts_above: int) -> _Verdict:
    """What the kernel does with an exec of *path*, which *scripts_above* #! scripts name as their
    interpreter in turn. This is an exception to I14, that the observer opens no file between a
    test's setup and its teardown: I15 needs the first BINPRM_BUF_SIZE bytes of each candidate and
    interpreter read when the test spawns. The reads go through the posix module, which no
    interception wraps, so the I14 guard of the observer's tests cannot see them."""
    if not _is_executable_file(path):
        return _Fails()
    header = _exec_header(path)
    if header is None:
        return _Unknown(f'{os.fsdecode(path)} cannot be read')
    if header.startswith(_ELF_MAGIC):
        return _Runs()
    if header.startswith(b'#!'):
        return _script_verdict(path, header, base, scripts_above)
    return _Unknown(f'{os.fsdecode(path)} is neither ELF nor a #! script, and binfmt_misc may run it')


def _script_verdict(path: bytes, header: bytes, base: bytes | None, scripts_above: int) -> _Verdict:
    """binfmt_script's reading of a #! line: the interpreter runs from after leading blanks to the
    first space, tab or NUL, resolved as the script's own path is."""
    if scripts_above > _SCRIPT_INTERPRETER_LIMIT:
        return _Unknown(f'its #! interpreters nest deeper than the {_SCRIPT_INTERPRETER_LIMIT} execve allows')
    line, newline, _ = header[2:].partition(b'\n')
    if not newline:
        return _Unknown(f'the #! line of {os.fsdecode(path)} does not end within {_EXEC_HEADER_BYTES} bytes')
    interpreter = _INTERPRETER_END.split(line.lstrip(b' \t'), maxsplit=1)[0]
    if not interpreter:
        return _Unknown(f'the #! line of {os.fsdecode(path)} names no interpreter')
    return _exec_verdict(_anchored(interpreter, base), base, scripts_above + 1)


def _exec_header(path: bytes) -> bytes | None:
    try:
        descriptor = posix.open(path, posix.O_RDONLY | posix.O_CLOEXEC)
    except OSError:
        return None
    try:
        return posix.read(descriptor, _EXEC_HEADER_BYTES)
    except OSError:
        return None
    finally:
        posix.close(descriptor)


def _is_executable_file(path: bytes) -> bool:
    """A regular file this process may execute; the kernel refuses any other with EACCES."""
    try:
        return posix.access(path, os.X_OK) and stat.S_ISREG(posix.stat(path).st_mode)
    except OSError:
        return False


def _env_value(env: Sequence[bytes], name: bytes) -> bytes | None:
    for entry in env:
        key, _, value = entry.partition(b'=')
        if key == name:
            return value
    return None


@dataclass(frozen=True)
class _Tracing:
    """How one install traces: its Tracer and the directory its traces are written into."""

    tracer: Tracer
    directory: Path


@dataclass(frozen=True, eq=False)
class _Install:
    """One install: how it traces, or why it does not, and its claim."""

    tracing: _Tracing | NotTracing
    claim: Claim


class _Hook:
    """The one replacement of subprocess._fork_exec, shared by every install and in place while
    any install exists; the installs are republished whole, so a spawn reads them without a lock."""

    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.installs: tuple[_Install, ...] = ()
        self.original: Callable[..., int] | None = None
        self.use_posix_spawn: bool = False
        self.sequence = itertools.count()

    def add(self, install: _Install) -> None:
        with self.lock:
            if not self.installs:
                self.original = vars(subprocess)[_FORK_EXEC]
                self.use_posix_spawn = vars(subprocess)[_USE_POSIX_SPAWN]
                setattr(subprocess, _FORK_EXEC, _hooked_fork_exec)
                setattr(subprocess, _USE_POSIX_SPAWN, False)
            self.installs = (*self.installs, install)

    def remove(self, install: _Install) -> None:
        with self.lock:
            if install not in self.installs:
                return
            self.installs = tuple(other for other in self.installs if other is not install)
            if not self.installs:
                setattr(subprocess, _FORK_EXEC, self.original)
                setattr(subprocess, _USE_POSIX_SPAWN, self.use_posix_spawn)
                self.original = None


_HOOK = _Hook()


@dataclass(frozen=True)
class Installed:
    """An install: the tracer it traces with, or why it does not, and its uninstall."""

    tracer: Tracer | NotTracing
    uninstall: Callable[[], None]


def install(tracer: Tracer | NotTracing, claim: Claim) -> Installed:
    """Hand each child that *claim* takes, given the spawning frame, to the sink it returns: as a
    StartedChild under *tracer*, or an UntracedChild. The newest install whose claim returns a sink
    takes a child, so no child is traced twice. Without a trace directory, or a _fork_exec to hook,
    it installs untraced, saying why, rather than raise. The uninstall removes this install's trace
    directory; the hook leaves when the last install does."""
    if not has_fork_exec():
        return Installed(NOT_HOOKABLE, lambda: None)
    tracing = _tracing(tracer)
    registered = _Install(tracing, claim)
    _HOOK.add(registered)

    def uninstall() -> None:
        _HOOK.remove(registered)
        if isinstance(tracing, _Tracing):
            shutil.rmtree(tracing.directory, ignore_errors=True)
    return Installed(tracing.tracer if isinstance(tracing, _Tracing) else tracing, uninstall)


def _tracing(tracer: Tracer | NotTracing) -> _Tracing | NotTracing:
    if isinstance(tracer, NotTracing):
        return tracer
    try:
        return _Tracing(tracer, Path(tempfile.mkdtemp(prefix='df-child-trace-')))
    except OSError as exc:
        return NotTracing(f'no directory for the traces: {type(exc).__name__}: {exc}')


def _hooked_fork_exec(
    args: Sequence[_Arg], executable_list: Sequence[bytes], close_fds: bool, fds_to_keep: tuple[int, ...],
    cwd: _Arg | None, env_list: Sequence[bytes] | None, *rest: Any,
) -> int:
    original = _HOOK.original
    if original is None:
        raise RuntimeError('df_child_trace: the _fork_exec hook ran after its last uninstall')
    frame = sys._getframe(1)
    for registered in reversed(_HOOK.installs):
        sink = registered.claim(frame)
        if sink is not None:
            return _spawn(registered, sink, original, (args, executable_list, close_fds, fds_to_keep, cwd, env_list),
                          rest)
    return original(args, executable_list, close_fds, fds_to_keep, cwd, env_list, *rest)


def _spawn(
    registered: _Install, sink: Sink, original: Callable[..., int], first: tuple[Any, ...], rest: tuple[Any, ...],
) -> int:
    args, _, close_fds, fds_to_keep, cwd, _ = first
    command = tuple(os.fsdecode(arg) for arg in args)
    traced = _traced(registered.tracing, command, first)
    if isinstance(traced, Unwrapped):
        pid = original(*first, *rest)
        sink(UntracedChild(command, traced.reason))
        return pid
    started, (new_args, new_executables, new_env) = traced
    pid = original(new_args, new_executables, close_fds, fds_to_keep, cwd, new_env, *rest)
    sink(started)
    return pid


def _traced(
    tracing: _Tracing | NotTracing, command: tuple[str, ...], first: tuple[Any, ...],
) -> tuple[StartedChild, tuple[list[bytes], tuple[bytes, ...], list[bytes]]] | Unwrapped:
    """The child a traced spawn starts and the arguments that start it, all told before it is
    spawned so nothing can raise once it runs; or Unwrapped, saying why it runs untraced."""
    args, executable_list, _, _, cwd, env_list = first
    if isinstance(tracing, NotTracing):
        return Unwrapped(tracing.reason)
    started_in = _started_in(cwd)
    if isinstance(started_in, Unwrapped):
        return started_in
    stem = tracing.directory / f"{os.environ.get('PYTEST_XDIST_WORKER', 'master')}-{os.getpid()}-{next(_HOOK.sequence)}.st"
    trace = TracePaths(stem, stem.with_name(stem.name + '.lock'))
    wrapped = wrapped_spawn(args, executable_list, cwd, env_list, tracing.tracer, trace)
    if isinstance(wrapped, Unwrapped):
        return wrapped
    return StartedChild(command, trace, started_in, _oldpwd(env_list)), wrapped


def _started_in(cwd: _Arg | None) -> PurePosixPath | Unwrapped:
    """The directory the child starts in, told before it is spawned so nothing can raise once it
    runs: this process's directory is asked for only when *cwd* is not absolute, and one that
    cannot be told (it was removed) leaves the spawn unwrapped."""
    given = None if cwd is None else os.fsdecode(cwd)
    if given is not None and given.startswith('/'):
        return PurePosixPath(os.path.normpath(given))
    try:
        here = os.getcwd()
    except OSError as exc:
        return Unwrapped(f'the directory the child starts in cannot be told: {type(exc).__name__}: {exc}')
    return PurePosixPath(os.path.normpath(here if given is None else os.path.join(here, given)))


def _oldpwd(env_list: Sequence[bytes] | None) -> PurePosixPath | None:
    env = list(env_list) if env_list is not None else [key + b'=' + value for key, value in os.environb.items()]
    value = _env_value(env, b'OLDPWD')
    if value is None or not value.startswith(b'/'):
        return None
    return PurePosixPath(os.path.normpath(os.fsdecode(value)))


@dataclass(frozen=True)
class FinishedTrace:
    """Whether a started child's trace was final, and what it held when last read (None: no file)."""

    trace: ChildTrace
    parsed: ParsedTrace | None


def finish(
    child: StartedChild, *, deadline: float, clock: Callable[[], float] = time.monotonic,
    pause: Callable[[], object] | None = None,
) -> FinishedTrace:
    """Waits until *child*'s tracer is gone or *clock* passes *deadline*. Gone means its lock is
    free over a trace file naming a pid, a file that will not change again: the trace is final
    when every pid in it has ended, and not final otherwise, as when a tracer killed early
    released its lock with exits missing. Reads go through io.open_code, which no interception
    wraps, and the default pause is an Event wait, not a sleep a cost-class raiser charges."""
    wait = pause if pause is not None else _pause
    while True:
        parsed = _read_trace(child) if lock_released(child.trace.lock) else None
        if parsed is not None and parsed.pids:
            return FinishedTrace(ChildTrace.FINAL if parsed.pids <= parsed.ended else ChildTrace.NOT_FINAL, parsed)
        if clock() >= deadline:
            parsed = parsed if parsed is not None else _read_trace(child)
            return FinishedTrace(ChildTrace.MISSING if parsed is None else ChildTrace.NOT_FINAL, parsed)
        wait()


def _pause() -> None:
    threading.Event().wait(_POLL_SECONDS)


def lock_released(lock: Path) -> bool:
    """Whether the tracer that created *lock* is gone: the file is there and nobody holds it."""
    try:
        with io.open_code(str(lock)) as handle:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return False
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            return True
    except FileNotFoundError:
        return False


def _read_trace(child: StartedChild) -> ParsedTrace | None:
    try:
        with io.open_code(str(child.trace.trace)) as handle:
            data = handle.read()
    except FileNotFoundError:
        return None
    return parse_trace(data, child.root_cwd)


@dataclass(frozen=True)
class BuiltShim:
    """The compiled shim, by its absolute path."""

    path: Path


@dataclass(frozen=True)
class ShimNotBuilt:
    """Why the shim could not be compiled."""

    reason: str


@dataclass(frozen=True)
class Compiled:
    """A compiled C program or library, by its absolute path."""

    path: Path


@dataclass(frozen=True)
class NotCompiled:
    """Why a C source could not be compiled."""

    reason: str


def compile_c(
    source: Path, directory: Path, *, flags: Sequence[str], defines: Mapping[str, str | int], suffix: str,
    path: str | None = None, libraries: Sequence[str] = (),
) -> Compiled | NotCompiled:
    """Compiles *source* into *directory* with the first of cc and gcc found on *path* (default:
    this process's PATH), each of *defines* a C string literal, or for an int an unsigned long
    long literal (a negative int is refused with ValueError). The output is named by the digest
    of the source, the flags, the defines and the libraries, so an existing build is reused and
    a changed one never is; a new one is renamed into place whole."""
    search = os.environ.get('PATH', os.defpath) if path is None else path
    compiler = next((found for name in _COMPILERS if (found := shutil.which(name, path=search)) is not None), None)
    if compiler is None:
        return NotCompiled(f"no C compiler ({' or '.join(_COMPILERS)}) on PATH {search!r}")
    arguments = (*flags, *(f'-D{name}={_c_literal(value)}' for name, value in sorted(defines.items())))
    digest = hashlib.sha256(source.read_bytes())
    for part in (*arguments, '--', *libraries, '--', suffix):
        digest.update(b'\0' + os.fsencode(part))
    target = directory.absolute() / f'{source.stem}-{digest.hexdigest()[:16]}{suffix}'
    if target.is_file():
        return Compiled(target)
    directory.mkdir(parents=True, exist_ok=True)
    partial = target.with_name(f'.{target.name}.{os.getpid()}.partial')
    compiled = subprocess.run(
        [compiler, *arguments, '-o', str(partial), str(source), *libraries],
        capture_output=True, text=True, check=False,
    )
    if compiled.returncode != 0:
        partial.unlink(missing_ok=True)
        return NotCompiled(f'{compiler} exited {compiled.returncode}: {_first_line(compiled.stderr)}')
    os.replace(partial, target)
    return Compiled(target)


def _c_literal(value: str | int) -> str:
    if isinstance(value, int):
        if value < 0:
            raise ValueError(f'a C define takes an int >= 0, got {value}')
        return f'{value}ULL'
    return _c_string(value)


def _c_string(value: str) -> str:
    """*value* as a C string literal: printable ASCII as itself; the quote and the backslash
    escaped; every other byte, and the '?' a trigraph starts with, in octal."""
    return '"' + ''.join(_c_character(byte) for byte in os.fsencode(value)) + '"'


def _c_character(byte: int) -> str:
    if byte in b'"\\':
        return '\\' + chr(byte)
    if 0x20 <= byte < 0x7F and byte != ord('?'):
        return chr(byte)
    return f'\\{byte:03o}'


def build_shim(directory: Path, *, path: str | None = None) -> BuiltShim | ShimNotBuilt:
    """Compiles SHIM_SOURCE into *directory* through compile_c, with the first of cc and gcc found
    on *path* (default: this process's PATH)."""
    compiled = compile_c(SHIM_SOURCE, directory, flags=_SHIM_FLAGS, defines={}, suffix='.so', path=path,
                         libraries=_SHIM_LIBRARIES)
    return BuiltShim(compiled.path) if isinstance(compiled, Compiled) else ShimNotBuilt(compiled.reason)


def has_fork_exec() -> bool:
    """Whether this interpreter's subprocess module has the _fork_exec the hook replaces."""
    return _FORK_EXEC in vars(subprocess)


def resolve(shim: Path, *, strace: Path = STRACE, hookable: Callable[[], bool] = has_fork_exec) -> Tracer | NotTracing:
    """probe_tracer's Tracer, once *hookable* says there is a hook point; otherwise NotTracing,
    saying why."""
    if not hookable():
        return NOT_HOOKABLE
    return probe_tracer(shim, strace=strace)


def probe_tracer(shim: Path, *, strace: Path = STRACE) -> Tracer | NotTracing:
    """A Tracer only when one probe run of *strace*, with the tracer's own -DD --seccomp-bpf and
    *shim* preloaded, exits 0 and its shim created the lock: so strace, ptrace, the seccomp
    filter and the shim all work here. Otherwise NotTracing, saying why; a refused ptrace lands
    here rather than in a child's result."""
    if not _is_executable_file(os.fsencode(strace)):
        return NotTracing(f'{strace} is not an executable file')
    if not shim.is_file():
        return NotTracing(f'the shim {shim} is not a file')
    with tempfile.TemporaryDirectory(prefix='df-child-trace-probe-') as scratch:
        lock = Path(scratch) / 'probe.lock'
        env = {**os.environ, PRELOAD_ENV: str(shim), LOCK_ENV: str(lock)}
        try:
            probed = subprocess.run(
                [str(strace), '-DD', '-f', '--seccomp-bpf', '-qq', '-o', os.devnull,
                 '-E', PRELOAD_ENV, '-E', LOCK_ENV, '--', _PROBE_TARGET],
                env=env, capture_output=True, text=True, timeout=_PROBE_TIMEOUT_SECONDS, check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            return NotTracing(f'the strace probe did not run: {type(exc).__name__}: {exc}')
        if probed.returncode != 0:
            return NotTracing(f'the strace probe exited {probed.returncode}: {_first_line(probed.stderr)}')
        if not lock.exists():
            return NotTracing(f'the strace probe ran but the shim {shim} took no lock')
    return Tracer(strace, shim)


def _first_line(text: str) -> str:
    return next((line.strip() for line in text.splitlines() if line.strip()), '(no output)')


def main(argv: Sequence[str]) -> int:
    parser = argparse.ArgumentParser(description='Build the child tracer shim.')
    parser.add_argument('--build-shim', required=True, type=Path, metavar='DIR',
                        help='compile the shim into DIR and print its absolute path')
    arguments = parser.parse_args(argv)
    built = build_shim(arguments.build_shim)
    if isinstance(built, ShimNotBuilt):
        print(built.reason, file=sys.stderr)
        return 1
    print(built.path)
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
