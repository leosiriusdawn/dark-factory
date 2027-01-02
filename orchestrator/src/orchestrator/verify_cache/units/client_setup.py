"""What the compiled test-unit client reads, written once per session and policy by ``prepare``
(plans/verify-result-cache-prd-a8-recorded-runs.md A8.4, leaf B).

The client conf, <session>/client/<policy_key>, holds everything df_verify_units_client.c needs to
run a unit without starting Python: a copy of the policy file's bytes (the client runs ``prepare``
again when the file differs), the variables to fix and remove (the policy's, and the session's
dispatcher variables), the units never to trace, the classes the session does not list (their units
run untraced, and ask no decision), those it lists as unobserved (their units run untraced, and are
decided), whether the session is a retry and whether its canary failed
(either way its units do the same), and the strace command line rendered by
df_child_trace.strace_template, or why there is no tracer. It also carries the checkout's root and
second roots, for the collector. That client is the conf's one reader in C; write_client_conf is its
one writer, and read_client_conf its reader for the collector and the tests.

prepare is also where a session's first call, whichever it is, comes by before anything of the
session is decided. So it runs the canary of a session that is due one (A8.6), under the same lock,
and puts what came of it in session.json, where every later call finds it. One that was cut off
leaves the session due, and the next call runs it.

The format is tagged_fields.py's framing, so the client needs no JSON or TOML parser.
"""
from __future__ import annotations

import fcntl
import os
import subprocess
import sys
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime
from pathlib import Path
from typing import Final

from df_child_trace import NotTracing, StraceTemplate, Tracer, strace_template
from df_child_trace_writes import UNIT_TRACE_CALLS
from shared.safe_io import atomic_write_text

from orchestrator.verify_cache.units import journal, tagged_fields
from orchestrator.verify_cache.units.documents import (
    CanaryState,
    DocumentError,
    Session,
    TestUnitClass,
    dump_session,
    load_policy,
    load_session,
)

CONF_VERSION: Final = b'df-verify-units-conf/1\n'

#: FNV-1a 64-bit, which fnv1a_hex and the client both hash with.
FNV_OFFSET: Final = 0xCBF29CE484222325
FNV_PRIME: Final = 0x100000001B3
_FNV_MASK: Final = (1 << 64) - 1
#: Each tag of the conf and how many values follow it.
_ROOT, _RETRY, _POLICY, _FIX, _REMOVE, _NEVER_TRACE = 'root', 'retry', 'policy', 'fix', 'remove', 'never_trace'
_CANARY_FAILED, _OFF_CLASS, _UNOBSERVED_CLASS = 'canary_failed', 'off_class', 'unobserved_class'
_SECOND_ROOT, _STRACE_ARG, _STRACE_ENV, _NOT_TRACING = 'second_root', 'strace_arg', 'strace_env', 'not_tracing'
_ARITY: Final = {
    _ROOT: 1, _RETRY: 1, _CANARY_FAILED: 1, _POLICY: 1, _FIX: 2, _REMOVE: 1, _NEVER_TRACE: 1, _OFF_CLASS: 1,
    _UNOBSERVED_CLASS: 1, _SECOND_ROOT: 1, _STRACE_ARG: 1, _STRACE_ENV: 2, _NOT_TRACING: 1,
}
_ONCE: Final = frozenset({_ROOT, _RETRY, _CANARY_FAILED, _POLICY})
_FLAGS: Final = {b'0': False, b'1': True}
_FLAG_BYTES: Final = {flag: said for said, flag in _FLAGS.items()}


class PolicyRefused(ValueError):
    """The policy file did not load; the text is the loader's."""


@dataclass(frozen=True)
class CanaryRun:
    """What came of the canary prepare was given: PASSED, or FAILED and *why*."""

    state: CanaryState
    why: str | None = None


@dataclass(frozen=True)
class ClientConf:
    """One session's conf for one policy file: the file's bytes, the variables (name, value) to fix
    and the names to remove, the units never to trace, the classes the session does not list
    and those it lists as unobserved, whether the session is a retry and whether its canary failed, the checkout's root and second
    roots, and strace's command line, or why there is no tracer."""

    policy: bytes
    fixed: tuple[tuple[str, str], ...]
    removed: tuple[str, ...]
    never_trace: tuple[str, ...]
    off_classes: tuple[TestUnitClass, ...]
    unobserved_classes: tuple[TestUnitClass, ...]
    retry: bool
    canary_failed: bool
    root: str
    second_roots: tuple[str, ...]
    tracer: StraceTemplate | NotTracing


def fnv1a_hex(data: bytes) -> str:
    """The FNV-1a 64-bit hash of *data*, in 16 hex digits, as the client computes it."""
    hashed = FNV_OFFSET
    for byte in data:
        hashed = ((hashed ^ byte) * FNV_PRIME) & _FNV_MASK
    return f'{hashed:016x}'


def policy_key(policy_path: str) -> str:
    """The hash of *policy_path*'s bytes: the conf's name, which the client computes the same way
    from the absolute path it was given."""
    return fnv1a_hex(os.fsencode(policy_path))


def prepare(
    session_dir: Path, policy_path: str | Path, *, shim: Path, probe: Callable[[Path], Tracer | NotTracing],
    spawn_collector: Callable[[Path], None], host: str, clock: Callable[[], datetime],
    top_level: Callable[[Path], Path], canary: Callable[[Path], CanaryRun],
) -> Path:
    """Writes the conf for *policy_path* in *session_dir* and returns its path. The first prepare
    of a session journals its first use, and then runs the *canary* in a directory of the session
    if one is due; any prepare starts the collector while none holds its lock. A policy that does not
    load is refused with a Fault and no conf. A relative *policy_path* is joined to the working
    directory by text, as the client joins it."""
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
        if not any(isinstance(line.record, journal.FirstUse) for line in journal.read_lines(session_dir)[0]):
            journal.append(session_dir, journal.FirstUse(host, os.getpid(), os.getsid(0), os.getcwd(), clock()))
        if session.canary is CanaryState.DUE:
            session = _with_canary_run(session, session_dir, canary)
        tracer = probe(shim)
        conf = ClientConf(
            policy=policy_bytes,
            fixed=tuple((row.name, row.value) for row in loaded.fix),
            removed=tuple(dict.fromkeys((*sorted(session.dispatcher_variables), *(row.name for row in loaded.remove)))),
            never_trace=tuple(row.unit for row in loaded.never_trace),
            off_classes=tuple(member for member in TestUnitClass if member not in session.classes),
            unobserved_classes=tuple(member for member in TestUnitClass if member in session.unobserved_classes),
            retry=session.retry,
            canary_failed=session.canary is CanaryState.FAILED,
            root=str(top_level(Path(policy).parent)),
            second_roots=loaded.second_roots,
            tracer=tracer if isinstance(tracer, NotTracing) else strace_template(
                tracer, also_trace=UNIT_TRACE_CALLS, cpu_report=True,
            ),
        )
        if not journal.collector_running(session_dir):
            spawn_collector(session_dir)
        target = client_dir / policy_key(policy)
        write_client_conf(target, conf)
    return target


def _with_canary_run(session: Session, session_dir: Path, canary: Callable[[Path], CanaryRun]) -> Session:
    """*session* with what came of its *canary*, which session.json now says too; a failed one
    journals why."""
    ran = canary(session_dir / journal.CANARY_DIR)
    if ran.state is CanaryState.FAILED:
        journal.append(session_dir, journal.Fault(None, f'the canary failed: {ran.why}'))
    told = replace(session, canary=ran.state)
    atomic_write_text(session_dir / journal.SESSION_FILE, dump_session(told))
    return told


def spawn_collector(session_dir: Path, *, entry: Path) -> None:
    """Starts the session's collector detached, through *entry* run by this interpreter as the
    client runs prepare: with -E, so no PYTHON* variable of the test runner's reaches it; its own
    session, stdio from and to /dev/null."""
    subprocess.Popen(
        [sys.executable, '-E', str(entry), 'collect', '--session', str(session_dir)],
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
        (_RETRY, [_FLAG_BYTES[conf.retry]]),
        (_CANARY_FAILED, [_FLAG_BYTES[conf.canary_failed]]),
        (_POLICY, [conf.policy]),
        *((_FIX, [name.encode(), value.encode()]) for name, value in conf.fixed),
        *((_REMOVE, [name.encode()]) for name in conf.removed),
        *((_NEVER_TRACE, [unit.encode()]) for unit in conf.never_trace),
        *((_OFF_CLASS, [member.value.encode()]) for member in conf.off_classes),
        *((_UNOBSERVED_CLASS, [member.value.encode()]) for member in conf.unobserved_classes),
        *((_SECOND_ROOT, [os.fsencode(root)]) for root in conf.second_roots),
    ]
    if isinstance(conf.tracer, NotTracing):
        fields.append((_NOT_TRACING, [conf.tracer.reason.encode()]))
    else:
        fields.extend((_STRACE_ARG, [os.fsencode(token)]) for token in conf.tracer.argv)
        fields.extend((_STRACE_ENV, [name.encode(), os.fsencode(value)]) for name, value in conf.tracer.env)
    temporary = target.with_name(f'.{target.name}.{os.getpid()}')
    temporary.write_bytes(tagged_fields.encode(CONF_VERSION, fields))
    os.replace(temporary, target)


def read_client_conf(path: Path) -> ClientConf:
    """The conf at *path*; tagged_fields.FieldsError when it is not one whole conf."""
    once: dict[str, bytes] = {}
    fixed: list[tuple[str, str]] = []
    lists: dict[str, list[bytes]] = {
        _REMOVE: [], _NEVER_TRACE: [], _OFF_CLASS: [], _UNOBSERVED_CLASS: [], _SECOND_ROOT: [], _STRACE_ARG: [],
    }
    strace_env: list[tuple[str, str]] = []
    not_tracing: str | None = None
    for tag, values in tagged_fields.decode(path.read_bytes(), CONF_VERSION, _ARITY, str(path)):
        if tag in _ONCE:
            if tag in once:
                raise tagged_fields.FieldsError(f'{path} names {tag!r} twice')
            once[tag] = values[0]
        elif tag == _FIX:
            fixed.append((values[0].decode(), values[1].decode()))
        elif tag == _STRACE_ENV:
            strace_env.append((values[0].decode(), os.fsdecode(values[1])))
        elif tag == _NOT_TRACING:
            not_tracing = values[0].decode()
        else:
            lists[tag].append(values[0])
    if missing := sorted(_ONCE - once.keys()):
        raise tagged_fields.FieldsError(f'{path} has no {missing} field')
    for flag in (_RETRY, _CANARY_FAILED):
        if once[flag] not in _FLAGS:
            raise tagged_fields.FieldsError(f'{path} has {flag} {once[flag]!r}, not 0 or 1')
    strace_argv = tuple(os.fsdecode(token) for token in lists[_STRACE_ARG])
    if (not_tracing is None) == (not strace_argv):
        raise tagged_fields.FieldsError(f'{path} must carry either a strace command line or why there is no tracer')
    return ClientConf(
        policy=once[_POLICY],
        fixed=tuple(fixed),
        removed=tuple(name.decode() for name in lists[_REMOVE]),
        never_trace=tuple(unit.decode() for unit in lists[_NEVER_TRACE]),
        off_classes=tuple(_class_named(name, path) for name in lists[_OFF_CLASS]),
        unobserved_classes=tuple(_class_named(name, path) for name in lists[_UNOBSERVED_CLASS]),
        retry=_FLAGS[once[_RETRY]],
        canary_failed=_FLAGS[once[_CANARY_FAILED]],
        root=os.fsdecode(once[_ROOT]),
        second_roots=tuple(os.fsdecode(root) for root in lists[_SECOND_ROOT]),
        tracer=NotTracing(not_tracing) if not_tracing is not None else StraceTemplate(strace_argv, tuple(strace_env)),
    )


def _class_named(name: bytes, path: Path) -> TestUnitClass:
    try:
        return TestUnitClass(name.decode())
    except ValueError as exc:
        raise tagged_fields.FieldsError(f'{path} names {name!r}, which is no class') from exc


@contextmanager
def _locked(directory: Path) -> Iterator[None]:
    """An exclusive flock on *directory* itself, so two clients preparing at once take turns."""
    descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC)
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX)
        yield
    finally:
        os.close(descriptor)
