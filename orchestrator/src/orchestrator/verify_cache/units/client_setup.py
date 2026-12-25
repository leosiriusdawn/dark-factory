"""What the compiled test-unit client reads, written once per session and policy by ``prepare``
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.4, leaf B).

The client conf, <session>/client/<policy_key>, holds everything df_verify_units_client.c needs to
run a unit without starting Python: a copy of the policy file's bytes (the client runs ``prepare``
again when the file differs), the variables to fix and remove, the units never to trace, whether
the session is a retry, and the strace command line rendered by df_child_trace.strace_template, or
why there is no tracer. It also carries the checkout's root and second roots, for the collector.
That client is the conf's one reader in C; write_client_conf is its one writer, and
read_client_conf its reader for the collector and the tests.

The format needs no JSON or TOML parser: a version line, then NUL-terminated fields, each a tag
followed by that tag's values, ending with the tag ``end``.
"""
from __future__ import annotations

import fcntl
import os
import subprocess
import sys
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Final

from df_child_trace import NotTracing, StraceTemplate, Tracer, strace_template
from df_child_trace_writes import UNIT_TRACE_CALLS
from shared.project_layout import source_checkout

from orchestrator.verify_cache.units import journal
from orchestrator.verify_cache.units.documents import DocumentError, load_policy, load_session

CONF_VERSION: Final = b'df-verify-units-conf/1\n'
#: The root entry the collector is started through.
ENTRY: Final = 'df_verify_units.py'

_FNV_OFFSET: Final = 0xCBF29CE484222325
_FNV_PRIME: Final = 0x100000001B3
_FNV_MASK: Final = (1 << 64) - 1
_NUL: Final = b'\0'
#: Each tag of the conf and how many values follow it.
_ROOT, _RETRY, _POLICY, _FIX, _REMOVE, _NEVER_TRACE = 'root', 'retry', 'policy', 'fix', 'remove', 'never_trace'
_SECOND_ROOT, _STRACE_ARG, _STRACE_ENV, _NOT_TRACING, _END = (
    'second_root', 'strace_arg', 'strace_env', 'not_tracing', 'end',
)
_ARITY: Final = {
    _ROOT: 1, _RETRY: 1, _POLICY: 1, _FIX: 2, _REMOVE: 1, _NEVER_TRACE: 1, _SECOND_ROOT: 1,
    _STRACE_ARG: 1, _STRACE_ENV: 2, _NOT_TRACING: 1, _END: 0,
}
_ONCE: Final = frozenset({_ROOT, _RETRY, _POLICY})
_FLAGS: Final = {b'0': False, b'1': True}


class ConfError(ValueError):
    """A client conf this module cannot read whole."""


class PolicyRefused(ValueError):
    """The policy file did not load; the text is the loader's."""


@dataclass(frozen=True)
class ClientConf:
    """One session's conf for one policy file: the file's bytes, the variables (name, value) to fix
    and the names to remove, the units never to trace, whether the session is a retry, the
    checkout's root and second roots, and strace's command line, or why there is no tracer."""

    policy: bytes
    fixed: tuple[tuple[str, str], ...]
    removed: tuple[str, ...]
    never_trace: tuple[str, ...]
    retry: bool
    root: str
    second_roots: tuple[str, ...]
    tracer: StraceTemplate | NotTracing


def policy_key(policy_path: str) -> str:
    """The FNV-1a 64-bit hash of *policy_path*'s bytes, in hex: the conf's name, which the client
    computes the same way from the absolute path it was given."""
    hashed = _FNV_OFFSET
    for byte in os.fsencode(policy_path):
        hashed = ((hashed ^ byte) * _FNV_PRIME) & _FNV_MASK
    return f'{hashed:016x}'


def prepare(
    session_dir: Path, policy_path: str | Path, *, shim: Path, probe: Callable[[Path], Tracer | NotTracing],
    spawn_collector: Callable[[Path], None], host: str, clock: Callable[[], datetime],
    top_level: Callable[[Path], Path],
) -> Path:
    """Writes the conf for *policy_path* in *session_dir* and returns its path. The first prepare
    of a session journals its first use; any prepare starts the collector while none holds its
    lock. A policy that does not load is refused with a Fault and no conf. A relative
    *policy_path* is joined to the working directory by text, as the client joins it."""
    policy = os.path.join(os.getcwd(), os.fspath(policy_path))
    client_dir = session_dir / journal.CLIENT_DIR
    client_dir.mkdir(exist_ok=True)
    with _locked(client_dir):
        session = load_session((session_dir / journal.SESSION_FILE).read_bytes())
        policy_bytes = Path(policy).read_bytes()
        try:
            loaded = load_policy(policy_bytes.decode())
        except (DocumentError, UnicodeDecodeError) as exc:
            journal.append(session_dir, journal.Fault(None, f'the policy {policy} is refused: {exc}'))
            raise PolicyRefused(str(exc)) from exc
        tracer = probe(shim)
        conf = ClientConf(
            policy=policy_bytes,
            fixed=tuple((row.name, row.value) for row in loaded.fix),
            removed=tuple(row.name for row in loaded.remove),
            never_trace=tuple(row.unit for row in loaded.never_trace),
            retry=session.retry,
            root=str(top_level(Path(policy).parent)),
            second_roots=loaded.second_roots,
            tracer=tracer if isinstance(tracer, NotTracing) else strace_template(
                tracer, also_trace=UNIT_TRACE_CALLS, cpu_report=True,
            ),
        )
        if not any(isinstance(record, journal.FirstUse) for record in journal.read_journal(session_dir)[0]):
            journal.append(session_dir, journal.FirstUse(host, os.getpid(), os.getsid(0), os.getcwd(), clock()))
        if not journal.collector_running(session_dir):
            spawn_collector(session_dir)
        target = client_dir / policy_key(policy)
        write_client_conf(target, conf)
    return target


def spawn_collector(session_dir: Path) -> None:
    """Starts the session's collector detached: its own session, stdio from and to /dev/null."""
    subprocess.Popen(
        [sys.executable, str(source_checkout() / ENTRY), 'collect', '--session', str(session_dir)],
        stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True,
    )


def git_top_level(directory: Path) -> Path:
    """The top level of the git checkout enclosing *directory*."""
    shown = subprocess.run(
        ['git', '-C', str(directory), 'rev-parse', '--show-toplevel'], capture_output=True, text=True, check=True,
    )
    return Path(shown.stdout.rstrip('\n'))


def write_client_conf(target: Path, conf: ClientConf) -> None:
    """Writes *conf* to a temporary name beside *target* and renames it into place, so a reader
    never sees part of it."""
    fields: list[tuple[str, Sequence[bytes]]] = [
        (_ROOT, [os.fsencode(conf.root)]),
        (_RETRY, [b'1' if conf.retry else b'0']),
        (_POLICY, [conf.policy]),
        *((_FIX, [name.encode(), value.encode()]) for name, value in conf.fixed),
        *((_REMOVE, [name.encode()]) for name in conf.removed),
        *((_NEVER_TRACE, [unit.encode()]) for unit in conf.never_trace),
        *((_SECOND_ROOT, [os.fsencode(root)]) for root in conf.second_roots),
    ]
    if isinstance(conf.tracer, NotTracing):
        fields.append((_NOT_TRACING, [conf.tracer.reason.encode()]))
    else:
        fields.extend((_STRACE_ARG, [os.fsencode(token)]) for token in conf.tracer.argv)
        fields.extend((_STRACE_ENV, [name.encode(), os.fsencode(value)]) for name, value in conf.tracer.env)
    fields.append((_END, []))
    data = bytearray(CONF_VERSION)
    for tag, values in fields:
        for value in (tag.encode(), *values):
            if _NUL in value:
                raise ValueError(f'the client conf field {tag} holds a NUL byte')
            data += value + _NUL
    temporary = target.with_name(f'.{target.name}.{os.getpid()}')
    temporary.write_bytes(bytes(data))
    os.replace(temporary, target)


def read_client_conf(path: Path) -> ClientConf:
    """The conf at *path*; ConfError when it is not one whole conf."""
    data = path.read_bytes()
    if not data.startswith(CONF_VERSION) or not data.endswith(_NUL):
        raise ConfError(f'{path} is not a whole {CONF_VERSION.decode().strip()} conf')
    tokens = iter(data[len(CONF_VERSION):-1].split(_NUL))
    once: dict[str, bytes] = {}
    fixed: list[tuple[str, str]] = []
    lists: dict[str, list[bytes]] = {_REMOVE: [], _NEVER_TRACE: [], _SECOND_ROOT: [], _STRACE_ARG: []}
    strace_env: list[tuple[str, str]] = []
    not_tracing: str | None = None
    for raw_tag in tokens:
        tag = raw_tag.decode()
        if tag not in _ARITY:
            raise ConfError(f'{path} has an unknown field {tag!r}')
        values = [next(tokens, None) for _ in range(_ARITY[tag])]
        if any(value is None for value in values):
            raise ConfError(f'{path} ends inside its field {tag!r}')
        present = [value for value in values if value is not None]
        if tag == _END:
            if next(tokens, None) is not None:
                raise ConfError(f'{path} has fields after its end')
            return _conf(path, once, fixed, lists, strace_env, not_tracing)
        if tag in _ONCE:
            if tag in once:
                raise ConfError(f'{path} names {tag!r} twice')
            once[tag] = present[0]
        elif tag == _FIX:
            fixed.append((present[0].decode(), present[1].decode()))
        elif tag == _STRACE_ENV:
            strace_env.append((present[0].decode(), os.fsdecode(present[1])))
        elif tag == _NOT_TRACING:
            not_tracing = present[0].decode()
        else:
            lists[tag].append(present[0])
    raise ConfError(f'{path} has no end field')


def _conf(
    path: Path, once: dict[str, bytes], fixed: list[tuple[str, str]], lists: dict[str, list[bytes]],
    strace_env: list[tuple[str, str]], not_tracing: str | None,
) -> ClientConf:
    if missing := sorted(_ONCE - once.keys()):
        raise ConfError(f'{path} has no {missing} field')
    if once[_RETRY] not in _FLAGS:
        raise ConfError(f'{path} has retry {once[_RETRY]!r}, not 0 or 1')
    strace_argv = tuple(os.fsdecode(token) for token in lists[_STRACE_ARG])
    if (not_tracing is None) == (not strace_argv):
        raise ConfError(f'{path} must carry either a strace command line or why there is no tracer')
    return ClientConf(
        policy=once[_POLICY],
        fixed=tuple(fixed),
        removed=tuple(name.decode() for name in lists[_REMOVE]),
        never_trace=tuple(unit.decode() for unit in lists[_NEVER_TRACE]),
        retry=_FLAGS[once[_RETRY]],
        root=os.fsdecode(once[_ROOT]),
        second_roots=tuple(os.fsdecode(root) for root in lists[_SECOND_ROOT]),
        tracer=NotTracing(not_tracing) if not_tracing is not None else StraceTemplate(strace_argv, tuple(strace_env)),
    )


@contextmanager
def _locked(directory: Path) -> Iterator[None]:
    """An exclusive flock on *directory* itself, so two clients preparing at once take turns."""
    descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        os.close(descriptor)
