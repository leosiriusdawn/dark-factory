"""What a test may cost: the cost-class vocabulary, its classifiers and its enforcement.

Every test belongs to one ordered class: small (no mark), medium, large or
host. A call that needs a higher class than the test declares is a violation.
The full definition, budgets and lanes live in ``docs/test-cost-classes.md``.

STDLIB + PYTEST ONLY, like ``df_pytest_isolation.py``: every test-root conftest
imports this module, and escalation's conftest stubs ``shared``.
"""
from __future__ import annotations

import asyncio
import contextlib
import enum
import functools
import glob
import inspect
import io
import ipaddress
import itertools
import json
import os
import shlex
import socket
import stat
import string
import subprocess
import sys
import tempfile
import threading
import time
import warnings
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parent


class CostClass(enum.IntEnum):
    SMALL = 0
    MEDIUM = 1
    LARGE = 2
    HOST = 3

    @property
    def label(self) -> str:
        return self.name.lower()

    @property
    def marker(self) -> str | None:
        return None if self is CostClass.SMALL else self.label

    @property
    def lane(self) -> str:
        return _LANES[self]


_GATE_LANE = 'every verify (task, merge and the offline lane)'
_OFF_GATE_LANE = "its module's cost-class-off-gate-<leg> offline-lane entry"
_LANES = MappingProxyType({
    CostClass.SMALL: _GATE_LANE,
    CostClass.MEDIUM: _GATE_LANE,
    CostClass.LARGE: _OFF_GATE_LANE,
    CostClass.HOST: _OFF_GATE_LANE,
})

COST_CLASS_MARKERS = MappingProxyType({c.marker: c for c in CostClass if c.marker is not None})

IMPLIED_COST_CLASSES = MappingProxyType({
    'integration': CostClass.HOST,
    'smoke': CostClass.HOST,
    'warm_lane_bash': CostClass.LARGE,
})


_CLASS_BY_MARKER = MappingProxyType({**IMPLIED_COST_CLASSES, **COST_CLASS_MARKERS})


def declared_cost_class(marker_names: Iterable[str]) -> CostClass:
    """The MAX class over the cost marks and the off-gate buckets in *marker_names*."""
    return max(
        (_CLASS_BY_MARKER.get(name, CostClass.SMALL) for name in marker_names),
        default=CostClass.SMALL,
    )


LARGE_EXECUTABLES = frozenset({
    'uv', 'uvx', 'pyright', 'basedpyright', 'npx', 'npm', 'node', 'bwrap',
    'cargo', 'docker', 'podman', 'playwright', 'chromium', 'pytest',
})
LARGE_PYTHON_MODULES = frozenset({'pytest', 'pyright'})
HOST_EXECUTABLES = frozenset({
    'systemctl', 'journalctl', 'loginctl', 'crontab', 'systemd-run', 'busctl',
})
SLEEP_THRESHOLD_SECS = 0.05
# Bound at import, so neither a test's fake nor another plugin's observer of
# these sees or steers the classifier's own PATH search and /proc reads.
_stat = os.stat
_access = os.access
_open = io.open
_listdir = os.listdir
_readlink = os.readlink


def _which(program: str, *, path: str) -> str | None:
    """``shutil.which`` for POSIX, probing only through the functions bound above."""
    if _names_a_path(program):
        return program if _is_executable_file(program) else None
    candidates = (os.path.join(directory, program) for directory in dict.fromkeys(path.split(os.pathsep)))
    return next((candidate for candidate in candidates if path and _is_executable_file(candidate)), None)


def _is_executable_file(candidate: str) -> bool:
    try:
        mode = _stat(candidate).st_mode
    except (OSError, ValueError):
        return False
    return stat.S_ISREG(mode) and _access(candidate, os.X_OK)


def _is_under(path: Path, root: Path) -> bool:
    return path.is_relative_to(root.resolve())


def _python_module(argv: Sequence[str]) -> str | None:
    if not os.path.basename(argv[0]).startswith('python'):
        return None
    for flag, value in zip(argv[1:], argv[2:], strict=False):
        if flag == '-m':
            return value
    return None


def classify_spawn(
    argv: Sequence[str], *, environ: Mapping[str, str], repo_root: Path, temp_root: Path, cwd: str | None = None,
) -> CostClass:
    """The class a spawn of *argv* in *cwd* with the environment *environ* requires.

    A bare program name resolves on PATH, and a relative program path against
    *cwd*, the spawn's working directory (this process's own when None). The
    spawn requires the most any command it runs does: see ``_commands_run``.
    """
    roots = {'repo_root': repo_root, 'temp_root': temp_root, 'cwd': cwd}
    return max(
        (_classify_program(run.argv, path_env=run.path, **roots) for run in _commands_run(argv, environ)),
        default=CostClass.MEDIUM,
    )


@dataclass(frozen=True)
class _Run:
    """One command a spawn runs, and the PATH its program resolves on."""

    argv: Sequence[str]
    path: str


@dataclass(frozen=True)
class _SimpleCommand:
    """A command's words, after the NAME=VALUE assignments that open it."""

    assignments: tuple[str, ...]
    words: tuple[str, ...]


def _commands_run(argv: Sequence[str], environ: Mapping[str, str]) -> list[_Run]:
    """*argv*, then, recursively, the command each exec wrapper runs and the commands each -c script runs."""
    run: list[_Run] = []
    pending = [_Run(argv, os.pathsep.join(os.get_exec_path(environ)))]
    while pending:
        command = pending.pop()
        run.append(command)
        wrapper = _EXEC_WRAPPERS.get(os.path.basename(command.argv[0]))
        if wrapper is None:
            pending.extend(_script_runs(_shell_commands(command.argv), command.path, environ))
            continue
        wrapped = _wrapped_command(command.argv, wrapper)
        if wrapped is not None:
            pending.append(_Run(wrapped.words, _path_after(wrapped.assignments, command.path, environ)))
    return run


def _script_runs(statements: Iterable[_SimpleCommand], path: str, environ: Mapping[str, str]) -> list[_Run]:
    """The commands a script's *statements* run, each on the PATH in force there.

    A statement of assignments only, or an ``export``, sets PATH for the rest of
    the script; the assignments opening a command set it for that command alone.
    """
    runs: list[_Run] = []
    for statement in statements:
        if not statement.words:
            path = _path_after(statement.assignments, path, environ)
        elif statement.words[0] == 'export':
            path = _path_after(statement.words[1:], path, environ)
        else:
            runs.append(_Run(statement.words, _path_after(statement.assignments, path, environ)))
    return runs


_PATH = 'PATH'


def _path_after(assignments: Iterable[str], path: str, environ: Mapping[str, str]) -> str:
    """*path* once each PATH=VALUE in *assignments* applies, ``$NAME`` and ``${NAME}`` read from *environ*."""
    for assignment in assignments:
        name, equals, value = assignment.partition('=')
        if equals and name == _PATH:
            path = string.Template(value).safe_substitute({**environ, _PATH: path})
    return path


@dataclass(frozen=True)
class _ExecWrapper:
    """How a program that runs another command reads its own arguments first.

    *operands* are the positional arguments before the command (timeout's
    DURATION); *assignments* admits NAME=VALUE before it (env); an option in
    *lookups* makes the wrapper look the command up without running it.
    """

    options_with_a_value: frozenset[str] = frozenset()
    operands: int = 0
    assignments: bool = False
    lookups: frozenset[str] = frozenset()


_EXEC_WRAPPERS = MappingProxyType({
    'exec': _ExecWrapper(options_with_a_value=frozenset({'-a'})),
    'command': _ExecWrapper(lookups=frozenset({'-v', '-V'})),
    'env': _ExecWrapper(
        options_with_a_value=frozenset({'-u', '--unset', '-C', '--chdir', '-S', '--split-string'}),
        assignments=True,
    ),
    'timeout': _ExecWrapper(options_with_a_value=frozenset({'-s', '--signal', '-k', '--kill-after'}), operands=1),
    'nice': _ExecWrapper(options_with_a_value=frozenset({'-n', '--adjustment'})),
    'ionice': _ExecWrapper(options_with_a_value=frozenset({
        '-c', '--class', '-n', '--classdata', '-p', '--pid', '-P', '--pgid', '-u', '--uid',
    })),
    'setsid': _ExecWrapper(),
    'stdbuf': _ExecWrapper(options_with_a_value=frozenset({'-i', '-o', '-e', '--input', '--output', '--error'})),
})


def _wrapped_command(argv: Sequence[str], wrapper: _ExecWrapper) -> _SimpleCommand | None:
    """The command *wrapper*'s *argv* runs, with the assignments it makes; None when it only looks one up or names none.

    Any ``-…`` word is an option (an attached value, ``--signal=KILL``, nice's
    legacy ``-19``, env's lone ``-``); a listed one also takes the next word.
    """
    words = list(argv[1:])
    start = 0
    while start < len(words) and words[start].startswith('-'):
        option = words[start]
        if option in wrapper.lookups:
            return None
        if option == '--':
            start += 1
            break
        start += 2 if option in wrapper.options_with_a_value else 1
    assigned_from = start
    while wrapper.assignments and start < len(words) and _is_assignment(words[start]):
        start += 1
    command = words[start + wrapper.operands:]
    return _SimpleCommand(tuple(words[assigned_from:start]), tuple(command)) if command else None


_SHELLS = frozenset({'sh', 'bash', 'dash', 'zsh'})
_SHELL_LONG_OPTIONS_WITH_A_VALUE = frozenset({'--rcfile', '--init-file'})
_SHELL_PUNCTUATION = '();<>|&\n'
_SHELL_SEPARATOR_CHARACTERS = frozenset(';&|()\n')
_SHELL_KEYWORDS = frozenset({
    '!', '{', '}', 'if', 'then', 'else', 'elif', 'fi', 'do', 'done', 'while', 'until', 'time',
    'for', 'case', 'esac', 'select', 'function', 'in', 'coproc',
})


def _shell_script(argv: Sequence[str]) -> str | None:
    """The SCRIPT a ``<shell> [options] -c SCRIPT`` argv runs; None for any other argv.

    ``-c`` may sit in a short-option cluster (``-lc``, ``-ec``), and a cluster
    ending in ``o`` or ``O`` takes the next argument as its value. A shell left
    in noexec mode (``-n``, ``-o noexec``) only parses SCRIPT, so it runs none.
    """
    if os.path.basename(argv[0]) not in _SHELLS:
        return None
    command_mode = noexec = False
    script = None
    arguments = iter(argv[1:])
    for argument in arguments:
        if argument == '--':
            script = next(arguments, None)
            break
        if argument in _SHELL_LONG_OPTIONS_WITH_A_VALUE:
            next(arguments, None)
        elif argument.startswith('--'):
            continue
        elif len(argument) > 1 and argument[0] in '-+':
            enabled = argument[0] == '-'
            command_mode = command_mode or (enabled and 'c' in argument[1:])
            if 'n' in argument[1:]:
                noexec = enabled
            if argument[-1] in 'oO':
                value = next(arguments, None)
                if argument[-1] == 'o' and value == 'noexec':
                    noexec = enabled
        else:
            script = argument
            break
    return script if command_mode and not noexec else None


def _shell_commands(argv: Sequence[str]) -> list[_SimpleCommand]:
    """The simple commands a ``<shell> [options] -c SCRIPT`` argv runs, best effort; none for any other argv.

    Newlines, operators and grouping separate commands. A keyword opening a
    command is not its program, and the assignments opening it are kept apart;
    a statement of assignments only has no words.
    """
    script = _shell_script(argv)
    if script is None:
        return []
    lexer = shlex.shlex(_CommentEndsAtItsNewline(script), posix=True, punctuation_chars=_SHELL_PUNCTUATION)
    lexer.whitespace = ' \t\r'
    lexer.whitespace_split = True
    try:
        words = list(lexer)
    except ValueError:
        return []
    statements: list[tuple[list[str], list[str]]] = [([], [])]
    for word in words:
        assignments, command = statements[-1]
        if _is_separator(word):
            statements.append(([], []))
        elif command:
            command.append(word)
        elif _is_assignment(word):
            assignments.append(word)
        elif word not in _SHELL_KEYWORDS:
            command.append(word)
    return [_SimpleCommand(tuple(assignments), tuple(command)) for assignments, command in statements
            if assignments or command]


class _CommentEndsAtItsNewline(io.StringIO):
    """A script whose ``readline`` leaves the newline unread.

    shlex skips a comment with ``readline``; the newline it leaves still separates commands.
    """

    def readline(self, size: int = -1, /) -> str:
        line = super().readline(size)
        if line.endswith('\n'):
            self.seek(self.tell() - 1)
        return line


def _is_separator(word: str) -> bool:
    """A redirection (``>&``, ``&>``) holds ``<`` or ``>``, so it is not a separator."""
    return bool(word) and set(word) <= _SHELL_SEPARATOR_CHARACTERS


def _is_assignment(word: str) -> bool:
    name, equals, _ = word.partition('=')
    return bool(equals) and name.isidentifier()


def _classify_program(
    argv: Sequence[str], *, path_env: str, repo_root: Path, temp_root: Path, cwd: str | None,
) -> CostClass:
    """What running *argv* costs, once it is settled which program runs.

    A program that cannot run costs a spawn, and so does a fake under *temp_root*. An
    unresolved bare toolchain is large only while its PATH reaches beyond *temp_root*.
    The full rule is in ``docs/test-cost-classes.md``.
    """
    program = os.path.join(cwd, argv[0]) if cwd is not None and _names_a_path(argv[0]) else argv[0]
    found = _which(program, path=path_env)
    if found is not None:
        return _classify_resolved(argv, Path(found).resolve(), repo_root=repo_root, temp_root=temp_root)
    if _names_a_path(argv[0]) or not _is_toolchain(argv):
        return CostClass.MEDIUM
    searched = (Path(entry).resolve() for entry in path_env.split(os.pathsep))
    return CostClass.LARGE if any(not _is_under(d, temp_root) for d in searched) else CostClass.MEDIUM


def _classify_resolved(argv: Sequence[str], program: Path, *, repo_root: Path, temp_root: Path) -> CostClass:
    if _is_under(program, temp_root):
        return CostClass.MEDIUM
    if _is_toolchain(argv):
        return CostClass.LARGE
    if os.path.basename(argv[0]) in HOST_EXECUTABLES and not _is_under(program, repo_root):
        return CostClass.HOST
    return CostClass.MEDIUM


def _names_a_path(program: str) -> bool:
    return any(separator and separator in program for separator in (os.sep, os.altsep))


def _is_toolchain(argv: Sequence[str]) -> bool:
    return os.path.basename(argv[0]) in LARGE_EXECUTABLES or _python_module(argv) in LARGE_PYTHON_MODULES


def _is_loopback(host: str) -> bool:
    if host == 'localhost':
        return True
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    mapped = getattr(address, 'ipv4_mapped', None)
    return address.is_loopback or (mapped is not None and mapped.is_loopback)


class Listener(enum.Enum):
    """Who serves a TCP port: nothing, this process or one it spawned, or a stranger."""

    NONE = 'none'
    OWN = 'own'
    STRANGER = 'stranger'


def classify_connect(family: int, address: object, *, listener: Callable[[int], Listener]) -> CostClass:
    """The class a connect to *address* in *family* requires.

    AF_UNIX is medium. Loopback is large when *listener* says a stranger serves
    the port, and medium otherwise. Any other address is host.
    """
    if family == socket.AF_UNIX:
        return CostClass.MEDIUM
    if family in (socket.AF_INET, socket.AF_INET6) and isinstance(address, tuple) and len(address) >= 2:
        host, port = address[0], address[1]
        if isinstance(host, bytes):
            host = host.decode('ascii', 'replace')
        if isinstance(host, str) and _is_loopback(host):
            served_by_a_stranger = isinstance(port, int) and listener(port) is Listener.STRANGER
            return CostClass.LARGE if served_by_a_stranger else CostClass.MEDIUM
    return CostClass.HOST


_TCP_TABLES = ('tcp', 'tcp6')
_TCP_LISTEN_STATE = '0A'
_SOCKET_LINK_PREFIX = 'socket:['
_SOCKET_LINK_SUFFIX = ']'


def listener_on(port: int, *, proc: Path, pid: int) -> Listener:
    """Who holds the TCP listener on *port* in *proc*'s tables: nothing, *pid*'s process tree, or a stranger.

    The tree is *pid* and every process reached through ``task/*/children``; a
    process that vanished mid-walk, or a file that cannot be read, is skipped.
    """
    listening = _listening_inodes(port, proc)
    if not listening:
        return Listener.NONE
    return Listener.OWN if listening & _tree_socket_inodes(pid, proc) else Listener.STRANGER


def _listening_inodes(port: int, proc: Path) -> set[str]:
    """The socket inodes of the LISTEN rows on *port*: local address, state and inode are columns 1, 3 and 9."""
    local_port = f':{port:04X}'
    inodes: set[str] = set()
    for table in _TCP_TABLES:
        for row in _proc_lines(proc / 'net' / table)[1:]:
            columns = row.split()
            if len(columns) > 9 and columns[1].endswith(local_port) and columns[3] == _TCP_LISTEN_STATE:
                inodes.add(columns[9])
    return inodes


def _tree_socket_inodes(pid: int, proc: Path) -> set[str]:
    inodes: set[str] = set()
    pending, seen = [pid], set()
    while pending:
        current = pending.pop()
        if current in seen:
            continue
        seen.add(current)
        process = proc / str(current)
        inodes |= _socket_inodes(process / 'fd')
        pending.extend(_children(process))
    return inodes


def _socket_inodes(fd_dir: Path) -> set[str]:
    inodes: set[str] = set()
    for fd in _proc_listing(fd_dir):
        try:
            link = _readlink(fd_dir / fd)
        except OSError:
            continue
        if link.startswith(_SOCKET_LINK_PREFIX) and link.endswith(_SOCKET_LINK_SUFFIX):
            inodes.add(link[len(_SOCKET_LINK_PREFIX):-len(_SOCKET_LINK_SUFFIX)])
    return inodes


def _children(process: Path) -> list[int]:
    tasks = process / 'task'
    return [
        int(child)
        for tid in _proc_listing(tasks)
        for line in _proc_lines(tasks / tid / 'children')
        for child in line.split()
    ]


def _proc_lines(path: Path) -> list[str]:
    try:
        with _open(path, encoding='ascii') as stream:
            return stream.read().splitlines()
    except OSError:
        return []


def _proc_listing(directory: Path) -> list[str]:
    try:
        return _listdir(directory)
    except OSError:
        return []


def classify_sleep(seconds: float) -> CostClass | None:
    return CostClass.MEDIUM if seconds >= SLEEP_THRESHOLD_SECS else None


VIRTUAL_CLOCK_ATTRIBUTE = 'clock_is_virtual'


def loop_clock_is_virtual(loop: asyncio.AbstractEventLoop) -> bool:
    """Whether *loop* declares that its clock jumps instead of waiting, so its sleeps pass no wall time.

    A declaration, not an inference from an overridden ``time()``: a loop
    that does not declare it is charged in full.
    """
    return getattr(loop, VIRTUAL_CLOCK_ATTRIBUTE, False) is True


def classify_walk(
    root: str | bytes | os.PathLike[str], *,
    repo_root: Path, temp_root: Path, prefixes: Iterable[Path], cwd: Path,
) -> CostClass | None:
    """The class a tree walk from *root* requires; a relative *root* resolves against *cwd*."""
    resolved = (cwd / os.fsdecode(root)).resolve()
    if _is_under(resolved, temp_root) or any(_is_under(resolved, prefix) for prefix in prefixes):
        return None
    return CostClass.MEDIUM if _is_under(resolved, repo_root) else CostClass.HOST


class Mode(enum.Enum):
    OFF = 'off'
    WARN = 'warn'
    RAISE = 'raise'


MODE_ENV = 'DF_COST_CLASS_MODE'
CENSUS_ENV = 'DF_COST_CLASS_CENSUS'
VERIFY_ROLE_ENV = 'DF_VERIFY_ROLE'
GATE_ROLES = frozenset({'task', 'merge'})
DEFAULT_MODE = Mode.RAISE


def resolve_mode(environ: Mapping[str, str]) -> Mode:
    value = environ.get(MODE_ENV)
    if value is None:
        return DEFAULT_MODE
    try:
        return Mode(value)
    except ValueError:
        allowed = ', '.join(repr(mode.value) for mode in Mode)
        raise pytest.UsageError(f'{MODE_ENV}={value!r} is not one of {allowed}') from None


class CallKind(enum.Enum):
    SPAWN = 'spawn'
    CONNECT = 'connect'
    SLEEP = 'sleep'
    WALK = 'walk'


@dataclass(frozen=True)
class CostfulCall:
    """One intercepted call: what it was (*detail*), the class it *required*, and where it came from.

    *task* is the qualified name of the coroutine of the asyncio task that made
    the call, or None outside any task.
    """

    kind: CallKind
    detail: str
    required: CostClass
    task: str | None = None


class CostClassViolation(Exception):
    """A call needed a higher cost class than its test declares (mode RAISE)."""


class CostClassWarning(UserWarning):
    """The same violation in mode WARN; a fresh UserWarning so no ``error:`` filter escalates it."""


_REMEDIES = MappingProxyType({
    CallKind.SPAWN: 'call the entry point in-process',
    CallKind.CONNECT: 'use an in-process fake',
    CallKind.SLEEP: 'inject the clock',
    CallKind.WALK: 'build the tree under tmp_path',
})


def violation_message(label: str, declared: CostClass, call: CostfulCall) -> str:
    detail = call.detail.encode('utf-8', 'backslashreplace').decode('utf-8')
    return (
        f'{label} is {declared.label} but {call.kind.value} `{detail}` requires '
        f'{call.required.label}: mark it {call.required.label} or {_REMEDIES[call.kind]}. '
        'See docs/test-cost-classes.md'
    )


Observer = Callable[[CostfulCall], None]


@dataclass
class Enforcement:
    """The observer that holds a scope to its *declared* class, as *mode* says."""

    declared: CostClass
    mode: Mode
    label: str
    violations: list[CostfulCall] = field(default_factory=list)

    def __call__(self, call: CostfulCall) -> None:
        self.check(call, self.label)

    def check(self, call: CostfulCall, where: str) -> None:
        """Hold *call* to the declared class, naming the offender *where* in any message."""
        if call.required <= self.declared:
            return
        self.violations.append(call)
        if self.mode is Mode.OFF:
            return
        message = violation_message(where, self.declared, call)
        if self.mode is Mode.RAISE:
            raise CostClassViolation(message)
        warnings.warn(CostClassWarning(message), stacklevel=4)


class _Scope:
    def __init__(self, observers: tuple[Observer, ...]) -> None:
        self.observers = observers


_thread_state = threading.local()


def _scope_stack() -> list[_Scope]:
    stack: list[_Scope] | None = getattr(_thread_state, 'stack', None)
    if stack is None:
        stack = _thread_state.stack = []
    return stack


@contextlib.contextmanager
def observing(*observers: Observer) -> Iterator[None]:
    """Send this thread's costful calls to *observers* only, until exit; none discards them."""
    scope = _Scope(observers)
    stack = _scope_stack()
    stack.append(scope)
    try:
        yield
    finally:
        stack.remove(scope)


@contextlib.contextmanager
def cost_class_scope(
    *, declared: CostClass, mode: Mode, label: str, observers: Iterable[Observer] = (),
) -> Iterator[Enforcement]:
    """Hold this thread's calls to *declared* until exit, feeding *observers* first.

    Enforcement observes last, so a raise never hides a call from the others.
    """
    install_interception()
    enforcement = Enforcement(declared, mode, label)
    with observing(*observers, enforcement):
        yield enforcement


def _charging_scope() -> _Scope | None:
    stack = _scope_stack()
    return stack[-1] if stack and stack[-1].observers else None


def _calling_task() -> str | None:
    try:
        task = asyncio.current_task()
    except RuntimeError:
        return None
    coroutine = None if task is None else task.get_coro()
    return None if coroutine is None else getattr(coroutine, '__qualname__', type(coroutine).__qualname__)


def _charge(scope: _Scope, call: CostfulCall | None) -> None:
    if call is not None:
        located = replace(call, task=_calling_task())
        for observer in scope.observers:
            observer(located)


CallOf = Callable[..., CostfulCall | None]


def _intercepting(original: Callable[..., Any], call_of: CallOf) -> Callable[..., Any]:
    if inspect.iscoroutinefunction(original):
        @functools.wraps(original)
        async def intercepted_coroutine(*args: Any, **kwargs: Any) -> Any:
            scope = _charging_scope()
            if scope is not None:
                _charge(scope, call_of(*args, **kwargs))
            return await original(*args, **kwargs)
        return intercepted_coroutine

    @functools.wraps(original)
    def intercepted(*args: Any, **kwargs: Any) -> Any:
        scope = _charging_scope()
        if scope is None:
            return original(*args, **kwargs)
        _charge(scope, call_of(*args, **kwargs))
        with observing():
            return original(*args, **kwargs)
    return intercepted


# Read once, at import: a test may re-base tempfile.tempdir onto a private dir
# (scripts/tests/conftest.py::private_tempdir), leaving its own tmp_path outside it.
_SESSION_TEMP_ROOT = Path(tempfile.gettempdir())


def _spawn_call(
    argv: Sequence[str], *, executable: str | bytes | os.PathLike[str] | None = None,
    env: Mapping[str, str] | None = None, cwd: str | bytes | os.PathLike[str] | None = None,
) -> CostfulCall:
    classified = [os.fsdecode(executable) if executable is not None else argv[0], *argv[1:]]
    required = classify_spawn(
        classified, environ=os.environ if env is None else env, repo_root=REPO_ROOT, temp_root=_SESSION_TEMP_ROOT,
        cwd=None if cwd is None else os.fsdecode(cwd),
    )
    return CostfulCall(CallKind.SPAWN, shlex.join(argv), required)


def _popen_call(self: subprocess.Popen[Any], *args: Any) -> CostfulCall:
    bound = _EXECUTE_CHILD_SIGNATURE.bind(self, *args).arguments
    given = bound['args']
    argv = [os.fsdecode(given)] if isinstance(given, (str, bytes, os.PathLike)) else [os.fsdecode(a) for a in given]
    if bound['shell']:
        argv = ['/bin/sh', '-c', *argv]
    return _spawn_call(argv, executable=bound['executable'], env=bound['env'], cwd=bound['cwd'])


_EXECUTE_CHILD_SIGNATURE = inspect.signature(vars(subprocess.Popen)['_execute_child'])


def _system_call(command: str | bytes) -> CostfulCall:
    return _spawn_call(['/bin/sh', '-c', os.fsdecode(command)])


def _posix_spawn_call(path: Any, argv: Sequence[Any], env: Mapping[str, str], *_: Any, **__: Any) -> CostfulCall:
    decoded = [os.fsdecode(a) for a in argv] or [os.fsdecode(path)]
    return _spawn_call(decoded, executable=path, env=env)


def _fork_call() -> CostfulCall:
    return CostfulCall(CallKind.SPAWN, 'os.fork()', CostClass.MEDIUM)


_PROC = Path('/proc')
# Every TCP port this process bound, on any thread, in scope or not: a test's
# server thread binds outside the test's scope.
_BOUND_PORTS: set[int] = set()


def _recording_bind(original: Callable[..., None]) -> Callable[..., None]:
    @functools.wraps(original)
    def recording_bind(sock: socket.socket, address: Any) -> None:
        original(sock, address)
        if sock.family in (socket.AF_INET, socket.AF_INET6):
            _BOUND_PORTS.add(sock.getsockname()[1])
    return recording_bind


def _listener_here(port: int) -> Listener:
    """A port this process bound is its own, which spares the /proc read (about 25 ms) for an in-process server."""
    if port in _BOUND_PORTS:
        return Listener.OWN
    return listener_on(port, proc=_PROC, pid=os.getpid())


def _connect_call(self: socket.socket, address: Any) -> CostfulCall:
    detail = f'{address[0]}:{address[1]}' if isinstance(address, tuple) else os.fsdecode(address)
    return CostfulCall(CallKind.CONNECT, detail, classify_connect(self.family, address, listener=_listener_here))


def _sleep_call(seconds: float, *_: Any, **__: Any) -> CostfulCall | None:
    required = classify_sleep(seconds)
    return None if required is None else CostfulCall(CallKind.SLEEP, repr(seconds), required)


def _asyncio_sleep_call(seconds: float, *_: Any, **__: Any) -> CostfulCall | None:
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        loop = None
    return None if loop is not None and loop_clock_is_virtual(loop) else _sleep_call(seconds)


_PREFIXES = tuple(Path(p) for p in {sys.prefix, sys.base_prefix, sys.exec_prefix, sys.base_exec_prefix})


def _walk_call_at(root: str) -> CostfulCall | None:
    required = classify_walk(
        root, repo_root=REPO_ROOT, temp_root=_SESSION_TEMP_ROOT, prefixes=_PREFIXES, cwd=Path.cwd(),
    )
    return None if required is None else CostfulCall(CallKind.WALK, root, required)


def _literal_root(pattern: str | bytes | os.PathLike[str]) -> str:
    """The directory a glob *pattern* searches: its components before the first wildcard."""
    components = os.fsdecode(pattern).split(os.sep)[:-1]
    literal = itertools.takewhile(lambda component: not glob.has_magic(component), components)
    return os.sep.join(literal) or os.curdir


def _os_walk_call(top: Any, *_: Any, **__: Any) -> CostfulCall | None:
    return _walk_call_at(os.fsdecode(top))


def _path_walk_call(self: Path, *_: Any, **__: Any) -> CostfulCall | None:
    return _walk_call_at(str(self))


_RECURSIVE_WILDCARD = '**'


def _path_rglob_call(self: Path, pattern: Any, *_: Any, **__: Any) -> CostfulCall | None:
    return _walk_call_at(os.path.join(self, _literal_root(pattern)))


def _path_glob_call(self: Path, pattern: Any, *_: Any, **__: Any) -> CostfulCall | None:
    """Only a ``**`` pattern walks; any other lists one directory, which costs nothing here."""
    if _RECURSIVE_WILDCARD not in os.fsdecode(pattern):
        return None
    return _path_rglob_call(self, pattern)


def _glob_call(
    pathname: Any, *_: Any, root_dir: Any = None, recursive: bool = False, **__: Any,
) -> CostfulCall | None:
    if not (recursive and _RECURSIVE_WILDCARD in os.fsdecode(pathname)):
        return None
    base = os.fsdecode(root_dir) if root_dir is not None else os.getcwd()
    return _walk_call_at(os.path.join(base, _literal_root(pathname)))


def _interception_points() -> tuple[tuple[object, str, CallOf], ...]:
    return (
        (subprocess.Popen, '_execute_child', _popen_call),
        (os, 'system', _system_call),
        (os, 'posix_spawn', _posix_spawn_call),
        (os, 'posix_spawnp', _posix_spawn_call),
        (os, 'fork', _fork_call),
        (socket.socket, 'connect', _connect_call),
        (socket.socket, 'connect_ex', _connect_call),
        (time, 'sleep', _sleep_call),
        (asyncio, 'sleep', _asyncio_sleep_call),
        (asyncio.tasks, 'sleep', _asyncio_sleep_call),
        (os, 'walk', _os_walk_call),
        (Path, 'walk', _path_walk_call),
        (Path, 'glob', _path_glob_call),
        (Path, 'rglob', _path_rglob_call),
        (glob, 'glob', _glob_call),
        (glob, 'iglob', _glob_call),
    )


@functools.cache
def install_interception() -> None:
    """Route every interception point through this thread's innermost scope, once per process.

    Never uninstalled: with no scope active each call passes straight through.
    """
    for owner, name, call_of in _interception_points():
        original = getattr(owner, name, None)
        if original is not None:
            setattr(owner, name, _intercepting(original, call_of))
    socket.socket.bind = _recording_bind(socket.socket.bind)


def item_cost_class(item: pytest.Item) -> CostClass:
    return declared_cost_class(mark.name for mark in item.iter_markers())


def runs_off_gate(cost_class: CostClass) -> bool:
    return cost_class >= CostClass.LARGE


def gate_refusal_message(nodeid: str, cost_class: CostClass, role: str) -> str:
    return (
        f'{nodeid} is {cost_class.label}: it belongs on {cost_class.lane}, and '
        f'{VERIFY_ROLE_ENV}={role} is a gate role. See docs/test-cost-classes.md'
    )


ItemObserver = Callable[[CostfulCall, str], None]
"""Sees each costful call charged to one item, with the phase or fixture it came through."""
ItemObserverFactory = Callable[[pytest.Item], ItemObserver]


@dataclass
class _ItemCharge:
    """One item's costful calls, each fed with its *via* to the item's observers, then held to its class.

    *parents* are the item's node ids, nearest first: pytest matches a fixture's
    baseid against them.
    """

    nodeid: str
    enforcement: Enforcement
    observers: tuple[ItemObserver, ...]
    parents: tuple[str, ...]
    param_indices: Mapping[str, int]
    fixtures_charged: set[str] = field(default_factory=set)

    @classmethod
    def of(cls, item: pytest.Item, mode: Mode, factories: Iterable[ItemObserverFactory]) -> _ItemCharge:
        callspec = getattr(item, 'callspec', None)
        return cls(
            item.nodeid, Enforcement(item_cost_class(item), mode, item.nodeid),
            observers=tuple(factory(item) for factory in factories),
            parents=tuple(node.nodeid for node in item.iter_parents()),
            param_indices=MappingProxyType(dict(callspec.indices) if callspec is not None else {}),
        )

    def observer(self, via: str) -> Observer:
        return functools.partial(self.observe, via=via)

    def observe(self, call: CostfulCall, *, via: str) -> None:
        for observer in self.observers:
            observer(call, via)
        self.enforcement.check(call, f'{self.nodeid} via {via}')

    def swallowed_violation(self) -> CostClassViolation:
        messages = (violation_message(self.nodeid, self.enforcement.declared, call)
                    for call in self.enforcement.violations)
        return CostClassViolation('the test caught its own cost-class violations:\n' + '\n'.join(messages))


_ITEM_CHARGE = pytest.StashKey[_ItemCharge]()
_GATE_REFUSAL = pytest.StashKey[str]()
_PLUGIN_NAME = 'df-cost-class'


def _recorder(calls: dict[CostfulCall, None]) -> Observer:
    def record(call: CostfulCall) -> None:
        calls[call] = None
    return record


@dataclass(frozen=True)
class _FixtureDefinition:
    """One definition of a fixture: where it is defined, and whether it requests the one it overrides."""

    argname: str
    baseid: str
    extends: bool

    @classmethod
    def of(cls, fixturedef: pytest.FixtureDef[object]) -> _FixtureDefinition:
        return cls(fixturedef.argname, fixturedef.baseid, fixturedef.argname in fixturedef.argnames)


_ParamCalls = dict[int | None, dict[CostfulCall, None]]


class _FixtureCosts:
    """What each wide fixture definition cost while it was set up, per param, plus prebuilds by argname."""

    def __init__(self) -> None:
        self._definitions: dict[str, dict[_FixtureDefinition, _ParamCalls]] = {}
        self._prebuilt: dict[str, dict[CostfulCall, None]] = {}

    def calls_of(self, definition: _FixtureDefinition, param_index: int | None) -> dict[CostfulCall, None]:
        by_definition = self._definitions.setdefault(definition.argname, {})
        return by_definition.setdefault(definition, {}).setdefault(param_index, {})

    def prebuilt(self, argname: str) -> dict[CostfulCall, None]:
        return self._prebuilt.setdefault(argname, {})

    def charged(self, argname: str, parents: Sequence[str], param_index: int | None) -> list[CostfulCall]:
        """The calls of the *argname* definition nearest *parents*, and of each definition it extends."""
        calls = list(self._prebuilt.get(argname, ()))
        by_definition = self._definitions.get(argname, {})
        visible = sorted((d for d in by_definition if d.baseid in parents), key=lambda d: parents.index(d.baseid))
        indices = (None,) if param_index is None else (None, param_index)
        for definition in visible:
            calls.extend(call for index in indices for call in by_definition[definition].get(index, ()))
            if not definition.extends:
                break
        return calls


class _CostClassPlugin:
    def __init__(self, mode: Mode) -> None:
        self.mode = mode
        self.item_observer_factories: tuple[ItemObserverFactory, ...] = ()
        self.fixture_costs = _FixtureCosts()
        self.running: _ItemCharge | None = None

    def charge_fixture(self, charge: _ItemCharge, argname: str) -> None:
        """Charge *charge*'s item, once, with what the *argname* definition it sees cost."""
        if argname in charge.fixtures_charged:
            return
        charge.fixtures_charged.add(argname)
        for call in self.fixture_costs.charged(argname, charge.parents, charge.param_indices.get(argname)):
            charge.observe(call, via=f'fixture:{argname}')

    def fixture_value_requested(self, argname: str) -> None:
        if self.running is not None:
            self.charge_fixture(self.running, argname)

    @pytest.hookimpl(trylast=True)
    def pytest_collection_modifyitems(self, items: list[pytest.Item]) -> None:
        role = os.environ.get(VERIFY_ROLE_ENV, '')
        if role not in GATE_ROLES:
            return
        for item in items:
            cost_class = item_cost_class(item)
            if runs_off_gate(cost_class):
                item.stash[_GATE_REFUSAL] = gate_refusal_message(item.nodeid, cost_class, role)

    @pytest.hookimpl(tryfirst=True, specname='pytest_runtest_setup')
    def pytest_runtest_setup_refusal(self, item: pytest.Item) -> None:
        refusal = item.stash.get(_GATE_REFUSAL, None)
        if refusal is not None:
            pytest.fail(refusal, pytrace=False)

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_setup(self, item: pytest.Item) -> Iterator[None]:
        charge = _ItemCharge.of(item, self.mode, self.item_observer_factories)
        item.stash[_ITEM_CHARGE] = self.running = charge
        with observing(charge.observer('setup')):
            result = yield
        for argname in item.fixturenames if isinstance(item, pytest.Function) else ():
            self.charge_fixture(charge, argname)
        return result

    @pytest.hookimpl(wrapper=True)
    def pytest_fixture_setup(
        self, fixturedef: pytest.FixtureDef[object], request: pytest.FixtureRequest,
    ) -> Iterator[object]:
        definition = _FixtureDefinition.of(fixturedef)
        if fixturedef.scope == 'function':
            self.fixture_costs.calls_of(definition, None)
            return (yield)
        param_index = getattr(request, 'param_index', None) if hasattr(request, 'param') else None
        with observing(_recorder(self.fixture_costs.calls_of(definition, param_index))):
            return (yield)

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_call(self, item: pytest.Item) -> Iterator[None]:
        charge = item.stash[_ITEM_CHARGE]
        with observing(charge.observer('call')):
            result = yield
        if self.mode is Mode.RAISE and charge.enforcement.violations:
            raise charge.swallowed_violation()
        return result

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_teardown(self, item: pytest.Item) -> Iterator[None]:
        self.running = None
        with observing():
            return (yield)


@dataclass
class _CensusRecord:
    """One item's census row: who it is, what it declared, how it ended, and every call charged to it.

    The outcome is the first report that did not pass, with its phase; an item
    that skipped measured nothing past the skip.
    """

    item: pytest.Item
    calls: list[tuple[str, CostfulCall]] = field(default_factory=list)
    outcome: str = 'passed'
    outcome_phase: str | None = None

    def observe(self, call: CostfulCall, via: str) -> None:
        self.calls.append((via, call))

    def settle(self, report: pytest.TestReport) -> None:
        if self.outcome_phase is None and not report.passed:
            self.outcome = 'xfailed' if report.skipped and hasattr(report, 'wasxfail') else report.outcome
            self.outcome_phase = report.when

    def row(self) -> dict[str, object]:
        item = self.item
        callspec = getattr(item, 'callspec', None)
        required = max((call.required for _, call in self.calls), default=CostClass.SMALL)
        return {
            'nodeid': item.nodeid,
            'path': str(item.path),
            'classes': [node.name for node in item.listchain() if isinstance(node, pytest.Class)],
            'function': item.originalname if isinstance(item, pytest.Function) else item.name,
            'callspec': None if callspec is None else callspec.id,
            'declared': item_cost_class(item).label,
            'required': required.label,
            'outcome': self.outcome,
            'outcome_phase': self.outcome_phase,
            'calls': [
                {
                    'kind': call.kind.value, 'detail': call.detail, 'required': call.required.label,
                    'via': via, 'task': call.task,
                }
                for via, call in self.calls
            ],
        }


_CENSUS_RECORD = pytest.StashKey[_CensusRecord]()
_CENSUS_PLUGIN_NAME = 'df-cost-class-census'


class _Census:
    """The census: one JSONL row per item, written under *census_dir* once the item is torn down."""

    def __init__(self, census_dir: Path) -> None:
        self.census_dir = census_dir

    def observer_for(self, item: pytest.Item) -> ItemObserver:
        record = item.stash[_CENSUS_RECORD] = _CensusRecord(item)
        return record.observe

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_makereport(self, item: pytest.Item) -> Generator[None, pytest.TestReport, pytest.TestReport]:
        report = yield
        record = item.stash.get(_CENSUS_RECORD, None)
        if record is not None:
            record.settle(report)
        if record is not None and report.when == 'teardown':
            worker = os.environ.get('PYTEST_XDIST_WORKER', 'main')
            with (self.census_dir / f'{worker}-{os.getpid()}.jsonl').open('a', encoding='utf-8') as sink:
                sink.write(json.dumps(record.row()) + '\n')
        return report


def arm_cost_class_enforcement(config: pytest.Config) -> None:
    """Hold every test of this session to its cost class, from ``pytest_configure``.

    Idempotent, because a session that collects several test roots runs each
    root's ``pytest_configure``. The mode is resolved once, here. Under
    ``DF_COST_CLASS_CENSUS`` the census is the first item observer.
    """
    if config.pluginmanager.has_plugin(_PLUGIN_NAME):
        return
    mode = resolve_mode(os.environ)
    install_interception()
    _install_fixture_value_interception()
    config.pluginmanager.register(_CostClassPlugin(mode), _PLUGIN_NAME)
    census = os.environ.get(CENSUS_ENV)
    if census:
        census_dir = Path(census)
        census_dir.mkdir(parents=True, exist_ok=True)
        recorder = _Census(census_dir)
        config.pluginmanager.register(recorder, _CENSUS_PLUGIN_NAME)
        add_item_observer(config, recorder.observer_for)


def add_item_observer(config: pytest.Config, factory: ItemObserverFactory) -> None:
    """Feed every item's costful calls to the observer *factory* makes for it, ahead of enforcement.

    Call from ``pytest_configure`` after ``arm_cost_class_enforcement(config)``.
    """
    plugin = config.pluginmanager.get_plugin(_PLUGIN_NAME)
    if not isinstance(plugin, _CostClassPlugin):
        raise pytest.UsageError('add_item_observer needs arm_cost_class_enforcement(config) to run first')
    plugin.item_observer_factories = (*plugin.item_observer_factories, factory)


_GETFIXTUREVALUE = 'getfixturevalue'


@functools.cache
def _install_fixture_value_interception() -> None:
    """Charge a fixture got with ``request.getfixturevalue`` like a requested one, cached or not."""
    original = getattr(pytest.FixtureRequest, _GETFIXTUREVALUE)

    @functools.wraps(original)
    def getfixturevalue(request: pytest.FixtureRequest, argname: str) -> Any:
        value = original(request, argname)
        plugin = request.config.pluginmanager.get_plugin(_PLUGIN_NAME)
        if isinstance(plugin, _CostClassPlugin):
            plugin.fixture_value_requested(argname)
        return value

    setattr(pytest.FixtureRequest, _GETFIXTUREVALUE, getfixturevalue)


def charge_to_fixture(config: pytest.Config, argname: str) -> contextlib.AbstractContextManager[None]:
    """Charge the wrapped work, done outside every fixture, to each test requesting *argname*.

    For a collection-time prebuild of a wide fixture's value. A no-op when
    *config*'s session is not armed.
    """
    plugin = config.pluginmanager.get_plugin(_PLUGIN_NAME)
    if not isinstance(plugin, _CostClassPlugin):
        return contextlib.nullcontext()
    return observing(_recorder(plugin.fixture_costs.prebuilt(argname)))
