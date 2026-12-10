"""The record a verify run keeps of the systemd scopes it started (task 7805).

A run records each ``df-verify-*.scope`` unit BEFORE it spawns it, holds an
exclusive flock on its record file for its whole life, and stops every scope
it recorded when it ends. The record lives in a per-project directory, so a
host that runs no orchestrator (a remote verify host) still has somewhere to
look after a run dies without stopping its scopes. A FREE flock is the only
evidence that a record's owner is dead: flock(2) locks die with the owner's
file descriptions, including on SIGKILL. Age and name tag are never evidence,
because on a shared host they classify a live run's scope as a leftover
(task 3501).
"""

from __future__ import annotations

import contextlib
import contextvars
import fcntl
import json
import logging
import os
import shutil
import subprocess
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Iterator
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

from shared.verify_scope_tag import parse_verify_scope_unit

logger = logging.getLogger(__name__)

SCOPE_KILL_ACTIONS: tuple[tuple[str, ...], ...] = (('kill', '--signal=SIGKILL'), ('stop',))
REGISTRY_DIR_NAME = '.verify_scope_runs'

_SYSTEMCTL_TIMEOUT_SECS = 10.0
_LOCK_RETRY_SECS = 0.1
_OPEN_ATTEMPTS = 3


class ScopeLiveness(StrEnum):
    GONE = 'gone'
    ACTIVE = 'active'
    UNKNOWN = 'unknown'


_SCOPE_GONE_STATES = frozenset({'inactive', 'failed'})
_SCOPE_ACTIVE_STATES = frozenset({
    'active', 'activating', 'deactivating', 'reloading', 'refreshing', 'maintenance',
})


def classify_is_active(stdout: str) -> ScopeLiveness:
    """Classify ``systemctl --user is-active`` output by the state it printed.

    The token decides, not the rc: is-active exits 3 for an inactive unit and
    4 for a GC'd or unknown one, printing ``inactive`` either way. Output with
    no known state (a failed call, or a state systemd added later) cannot
    confirm anything and is UNKNOWN.
    """
    lines = stdout.splitlines()
    state = lines[0].strip() if lines else ''
    if state in _SCOPE_GONE_STATES:
        return ScopeLiveness.GONE
    if state in _SCOPE_ACTIVE_STATES:
        return ScopeLiveness.ACTIVE
    return ScopeLiveness.UNKNOWN


def registry_dir(worktree_base: Path) -> Path:
    """The per-project directory holding one record per verify run."""
    return Path(worktree_base) / REGISTRY_DIR_NAME


def is_verify_scope_unit(unit: str) -> bool:
    return parse_verify_scope_unit(unit) is not None


class StopCause(StrEnum):
    RUN_END = 'run_end'
    WATCHDOG = 'watchdog'
    DEAD_RUN = 'dead_run'


@dataclass(frozen=True)
class ScopeStop:
    unit: str
    age_secs: float
    project: str


@dataclass(frozen=True)
class _RecordedScope:
    unit: str
    recorded_at: float


def _systemctl(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ['systemctl', '--user', *args],
        capture_output=True, text=True, errors='replace',
        timeout=_SYSTEMCTL_TIMEOUT_SECS, check=False,
    )


def _scope_liveness(unit: str) -> ScopeLiveness:
    try:
        return classify_is_active(_systemctl('is-active', unit).stdout)
    except (OSError, subprocess.SubprocessError):
        return ScopeLiveness.UNKNOWN


def _stop_scope(unit: str) -> bool:
    """Kill and stop *unit*; True only once it is confirmed gone."""
    for action in SCOPE_KILL_ACTIONS:
        with contextlib.suppress(OSError, subprocess.SubprocessError):
            _systemctl(*action, unit)
    return _scope_liveness(unit) is ScopeLiveness.GONE


def _stop_recorded(
    scopes: Iterable[_RecordedScope], project: str, cause: StopCause,
) -> tuple[list[ScopeStop], list[str]]:
    """Stop each recorded scope still running; return (stopped, survivors)."""
    stopped: list[ScopeStop] = []
    survivors: list[str] = []
    for scope in scopes:
        if _scope_liveness(scope.unit) is ScopeLiveness.GONE:
            continue
        if not _stop_scope(scope.unit):
            survivors.append(scope.unit)
            logger.warning(
                'Verify scope %s (project %s, cause %s) is STILL ACTIVE after kill and stop',
                scope.unit, project, cause,
            )
            continue
        stop = ScopeStop(scope.unit, max(0.0, time.time() - scope.recorded_at), project)
        stopped.append(stop)
        logger.warning(
            'Stopped verify scope %s (age %.1fs, project %s, cause %s)',
            stop.unit, stop.age_secs, project, cause,
        )
    return stopped, survivors


def _append_line(fd: int, entry: dict[str, object]) -> None:
    os.write(fd, (json.dumps(entry) + '\n').encode())


def _create_locked_record(directory: Path, project: str) -> tuple[Path, int]:
    run_id = uuid.uuid4().hex
    tmp = directory / f'.{run_id}.tmp'
    fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_APPEND | os.O_CLOEXEC, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        _append_line(fd, {'project': project, 'pid': os.getpid(), 'opened_at': time.time()})
        path = directory / f'{run_id}.jsonl'
        os.rename(tmp, path)
    except BaseException:
        os.close(fd)
        tmp.unlink(missing_ok=True)
        raise
    return path, fd


class ScopeRun:
    """One verify run's locked record of the scopes it started."""

    def __init__(self, path: Path, fd: int, project: str) -> None:
        self._path = path
        self._fd = fd
        self._project = project
        self._lock = threading.Lock()
        self._recorded: list[_RecordedScope] = []
        self._attempted: set[str] = set()
        self._gone: set[str] = set()
        self._closed = False

    @classmethod
    def open(cls, directory: Path, *, project: str) -> ScopeRun:
        """Create a record that is already locked by the time it is visible.

        A dead-run sweep can take the lock of a just-created ``.tmp`` before
        this run does and remove it; the rename then fails and a fresh record
        is tried.
        """
        directory.mkdir(parents=True, exist_ok=True)
        for _ in range(_OPEN_ATTEMPTS - 1):
            with contextlib.suppress(FileNotFoundError):
                return cls(*_create_locked_record(directory, project), project)
        return cls(*_create_locked_record(directory, project), project)

    def record(self, unit: str) -> None:
        """Record *unit* before it is spawned, so a dead run's sweep can find it."""
        if not is_verify_scope_unit(unit):
            raise ValueError(
                f'refusing to record {unit!r}: not a df-verify-<tag>-<instance>.scope name '
                '(shared.verify_scope_tag.parse_verify_scope_unit)'
            )
        scope = _RecordedScope(unit, time.time())
        with self._lock:
            if self._closed:
                raise RuntimeError(f'cannot record {unit!r}: the scope run is closed')
            self._recorded.append(scope)
            try:
                _append_line(self._fd, {'unit': unit, 'recorded_at': scope.recorded_at})
            except OSError as exc:
                logger.warning(
                    'Could not persist verify scope %s to %s (%s); the run still stops it '
                    'when it ends, but a dead-run sweep cannot', unit, self._path, exc,
                )

    def stop_all(self, cause: StopCause) -> list[ScopeStop]:
        """Stop every recorded scope not already attempted; safe from any thread."""
        if shutil.which('systemctl') is None:
            return []
        with self._lock:
            pending = [s for s in self._recorded if s.unit not in self._attempted]
            self._attempted.update(s.unit for s in pending)
        stopped, survivors = _stop_recorded(pending, self._project, cause)
        with self._lock:
            self._gone.update(s.unit for s in pending if s.unit not in survivors)
        return stopped

    def close(self) -> list[ScopeStop]:
        """Stop what the run recorded and release the lock, dropping the record only
        once every unit it names is confirmed gone, so a dead-run sweep retries the rest.
        """
        stopped = self.stop_all(StopCause.RUN_END)
        with self._lock:
            if self._closed:
                return stopped
            self._closed = True
            unconfirmed = [s.unit for s in self._recorded if s.unit not in self._gone]
            if unconfirmed:
                logger.warning(
                    'Keeping verify scope record %s (project %s): %s not confirmed gone; '
                    'the next dead-run sweep retries them', self._path, self._project,
                    ', '.join(unconfirmed),
                )
            else:
                self._path.unlink(missing_ok=True)
            os.close(self._fd)
        return stopped


@dataclass(frozen=True)
class _RunRecord:
    project: str
    scopes: tuple[_RecordedScope, ...]


_UNKNOWN_PROJECT = '<unknown>'


def _parse_record(path: Path, text: str) -> _RunRecord:
    """Parse a record's header and unit lines, skipping any torn or malformed line."""
    project = _UNKNOWN_PROJECT
    scopes: list[_RecordedScope] = []
    for number, line in enumerate(text.splitlines(), start=1):
        try:
            entry = json.loads(line)
            if number == 1:
                project = str(entry['project'])
            else:
                scopes.append(_RecordedScope(str(entry['unit']), float(entry['recorded_at'])))
        except (ValueError, KeyError, TypeError):
            logger.warning('Skipping malformed line %d of verify scope record %s', number, path)
    return _RunRecord(project, tuple(scopes))


def _verify_scopes_only(record: _RunRecord, path: Path) -> list[_RecordedScope]:
    """The record's scopes, re-checked at use: never stop a unit outside the namespace."""
    kept: list[_RecordedScope] = []
    for scope in record.scopes:
        if is_verify_scope_unit(scope.unit):
            kept.append(scope)
        else:
            logger.warning('Not stopping %r from verify scope record %s: not a verify scope', scope.unit, path)
    return kept


@dataclass(frozen=True)
class _SettleClock:
    monotonic: Callable[[], float]
    sleep: Callable[[float], None]


def _lock_if_owner_dead(path: Path, deadline: float, clock: _SettleClock) -> int | None:
    """An fd holding *path*'s exclusive lock, or None while a live run holds it.

    Retries a busy lock until *deadline* (on *clock*), which the whole sweep
    shares. None also when the record is already gone.
    """
    try:
        fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC)
    except OSError:
        return None
    while True:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return fd
        except BlockingIOError:
            remaining = deadline - clock.monotonic()
            if remaining <= 0:
                os.close(fd)
                logger.debug('Verify scope record %s is held by a live run', path)
                return None
            clock.sleep(min(_LOCK_RETRY_SECS, remaining))


def _read_fd(fd: int) -> str:
    chunks: list[bytes] = []
    while chunk := os.read(fd, 65536):
        chunks.append(chunk)
    return b''.join(chunks).decode('utf-8', 'replace')


def _reap_record(path: Path, deadline: float, clock: _SettleClock) -> list[ScopeStop]:
    """Stop a dead run's scopes; drop its record only once none survives."""
    fd = _lock_if_owner_dead(path, deadline, clock)
    if fd is None:
        return []
    try:
        record = _parse_record(path, _read_fd(fd))
        stopped, survivors = _stop_recorded(
            _verify_scopes_only(record, path), record.project, StopCause.DEAD_RUN,
        )
        if not survivors:
            path.unlink(missing_ok=True)
        return stopped
    finally:
        os.close(fd)


def _remove_abandoned_tmp(path: Path, clock: _SettleClock) -> None:
    """Drop a ``.tmp`` whose creator died before renaming it; it never holds a unit."""
    fd = _lock_if_owner_dead(path, clock.monotonic(), clock)
    if fd is None:
        return
    try:
        path.unlink(missing_ok=True)
    finally:
        os.close(fd)


def reap_dead_runs(
    directory: Path,
    *,
    settle_secs: float = 0.0,
    monotonic: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> list[ScopeStop]:
    """Stop the recorded scopes of every run in *directory* whose owner is dead.

    A record whose lock can be taken has no live owner. A busy lock is retried
    until one deadline, *settle_secs* from now on *monotonic*, shared by the
    whole sweep, so a just-killed owner can finish releasing it; still busy
    then means a live run, which is left alone. Scopes no record names are
    never touched.
    """
    if not directory.is_dir() or shutil.which('systemctl') is None:
        return []
    clock = _SettleClock(monotonic, sleep)
    deadline = monotonic() + settle_secs
    stopped: list[ScopeStop] = []
    for path in sorted(directory.iterdir()):
        if path.suffix == '.jsonl':
            stopped.extend(_reap_record(path, deadline, clock))
        elif path.name.startswith('.') and path.suffix == '.tmp':
            _remove_abandoned_tmp(path, clock)
    return stopped


_bound_run: contextvars.ContextVar[ScopeRun | None] = contextvars.ContextVar(
    'verify_scope_run', default=None,
)


def record_scope(unit: str) -> None:
    """Record *unit* in the scope run bound by :func:`scope_run`; a no-op when none is."""
    run = _bound_run.get()
    if run is not None:
        run.record(unit)


@contextlib.contextmanager
def scope_run(directory: Path, *, project: str) -> Iterator[ScopeRun]:
    """Sweep dead runs, then own a run whose scopes are stopped when the block exits."""
    reap_dead_runs(directory)
    run = ScopeRun.open(directory, project=project)
    token = _bound_run.set(run)
    try:
        yield run
    finally:
        _bound_run.reset(token)
        run.close()
