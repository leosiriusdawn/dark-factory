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
import fcntl
import json
import logging
import os
import re
import shutil
import subprocess
import threading
import time
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path

logger = logging.getLogger(__name__)

SCOPE_UNIT_PREFIX = 'df-verify-'
SCOPE_KILL_ACTIONS: tuple[tuple[str, ...], ...] = (('kill', '--signal=SIGKILL'), ('stop',))
REGISTRY_DIR_NAME = '.verify_scope_runs'

_SYSTEMCTL_TIMEOUT_SECS = 10.0
_LIVE_SCOPE_STATES = frozenset({'active', 'activating', 'deactivating'})
_VERIFY_SCOPE_UNIT = re.compile(re.escape(SCOPE_UNIT_PREFIX) + r'[A-Za-z0-9_.-]+\.scope')


def registry_dir(worktree_base: Path) -> Path:
    """The per-project directory holding one record per verify run."""
    return Path(worktree_base) / REGISTRY_DIR_NAME


def is_verify_scope_unit(unit: str) -> bool:
    return _VERIFY_SCOPE_UNIT.fullmatch(unit) is not None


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
        capture_output=True, text=True, timeout=_SYSTEMCTL_TIMEOUT_SECS, check=False,
    )


def _scope_active(unit: str) -> bool | None:
    """Whether *unit* is still running; None when systemctl cannot answer."""
    try:
        state = _systemctl('is-active', unit).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None
    return state in _LIVE_SCOPE_STATES


def _stop_scope(unit: str) -> bool:
    """Kill and stop *unit*; True only once it is confirmed gone."""
    for action in SCOPE_KILL_ACTIONS:
        with contextlib.suppress(OSError, subprocess.SubprocessError):
            _systemctl(*action, unit)
    return _scope_active(unit) is False


def _stop_recorded(
    scopes: Iterable[_RecordedScope], project: str, cause: StopCause,
) -> tuple[list[ScopeStop], list[str]]:
    """Stop each recorded scope still running; return (stopped, survivors)."""
    stopped: list[ScopeStop] = []
    survivors: list[str] = []
    for scope in scopes:
        if _scope_active(scope.unit) is False:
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


class ScopeRun:
    """One verify run's locked record of the scopes it started."""

    def __init__(self, path: Path, fd: int, project: str) -> None:
        self._path = path
        self._fd = fd
        self._project = project
        self._lock = threading.Lock()
        self._recorded: list[_RecordedScope] = []
        self._attempted: set[str] = set()
        self._closed = False

    @classmethod
    def open(cls, directory: Path, *, project: str) -> ScopeRun:
        """Create a record that is already locked by the time it is visible."""
        directory.mkdir(parents=True, exist_ok=True)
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
        return cls(path, fd, project)

    def record(self, unit: str) -> None:
        """Record *unit* before it is spawned, so a dead run's sweep can find it."""
        if not is_verify_scope_unit(unit):
            raise ValueError(f'refusing to record {unit!r}: not a {SCOPE_UNIT_PREFIX}*.scope unit')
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
        stopped, _ = _stop_recorded(pending, self._project, cause)
        return stopped

    def close(self) -> list[ScopeStop]:
        """Stop what the run recorded, then drop its record and release the lock."""
        stopped = self.stop_all(StopCause.RUN_END)
        with self._lock:
            if self._closed:
                return stopped
            self._closed = True
            self._path.unlink(missing_ok=True)
            os.close(self._fd)
        return stopped
