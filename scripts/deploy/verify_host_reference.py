"""The workstation's reference facts, read under the orchestrator daemon's environment.

A verify host must match what the workstation's verifies see, and those run
under the orchestrator daemon's environment, not under whichever shell runs
check_verify_host.py or verify_host_contract.py render. So the reference is
observed under the live environ of the daemon's main process (the one
scripts/systemd_unit_environment.py reads), with Python env selection scrubbed
as orchestrator/src/orchestrator/verify.py::_target_subprocess_env scrubs every
local verify spawn. VERIFY_HOST_DAEMON_PID names another process to stand for
the daemon. A daemon environment that cannot be read is refused, never
replaced by the calling shell's.
"""

import dataclasses
import sys
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType

# Bare sys.path calls, the one statement ruff's E402 lets an import follow.
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import _checkout as _checkout
from shared.python_env import without_python_env_selection
from systemd_unit_environment import (
    LiveEnviron,
    LiveEnvironEmpty,
    LiveEnvironUnreadable,
    LiveNotRead,
    NoLiveProcess,
    SystemdUnanswered,
    UnitEnvironment,
    UnitNotLoaded,
    inspect_unit,
    read_process_environ,
)
from verify_host_observe import EnvironmentFacts, observe_environment

DAEMON_UNIT = 'orchestrator-dark-factory.service'
DAEMON_PID_ENV = 'VERIFY_HOST_DAEMON_PID'
_REMEDY = f'; set {DAEMON_PID_ENV} to the pid of a running orchestrator to read its environment instead'


class DaemonEnvironmentUnread(ValueError):
    """The daemon's environment could not be read, so there is no reference to judge against."""


@dataclass(frozen=True)
class DaemonEnvironment:
    source: str
    environ: Mapping[str, str]


def read_daemon_environment(
    environ: Mapping[str, str],
    *,
    inspect: Callable[[str], UnitEnvironment] = inspect_unit,
) -> DaemonEnvironment:
    """The daemon's environment: the process *environ*'s VERIFY_HOST_DAEMON_PID names, else DAEMON_UNIT's."""
    pid_text = environ.get(DAEMON_PID_ENV)
    source, values = _named_process(pid_text) if pid_text else _unit_process(inspect)
    return DaemonEnvironment(source, MappingProxyType(without_python_env_selection(values)))


def _named_process(pid_text: str) -> tuple[str, Mapping[str, str]]:
    try:
        pid = int(pid_text)
    except ValueError:
        raise DaemonEnvironmentUnread(f'{DAEMON_PID_ENV}={pid_text!r} is not a process id') from None
    try:
        values = read_process_environ(pid)
    except OSError as exc:
        raise DaemonEnvironmentUnread(
            f'{DAEMON_PID_ENV}={pid}: cannot read that process\'s environ ({exc.strerror or exc})',
        ) from None
    if not values:
        raise DaemonEnvironmentUnread(f'{DAEMON_PID_ENV}={pid}: that process\'s environ holds no assignments')
    return f'process {pid} named by {DAEMON_PID_ENV}', values


def _unit_process(inspect: Callable[[str], UnitEnvironment]) -> tuple[str, Mapping[str, str]]:
    try:
        live = inspect(DAEMON_UNIT).live
    except (SystemdUnanswered, UnitNotLoaded) as exc:
        raise DaemonEnvironmentUnread(f'{DAEMON_UNIT}: {exc}{_REMEDY}') from None
    if not isinstance(live, LiveEnviron):
        raise DaemonEnvironmentUnread(f'{DAEMON_UNIT}: {_live_problem(live)}{_REMEDY}')
    return f'{DAEMON_UNIT} main process {live.pid}', live.values


def _live_problem(live: NoLiveProcess | LiveNotRead) -> str:
    match live:
        case NoLiveProcess():
            return 'the unit has no running main process'
        case LiveEnvironUnreadable(pid=pid, path=path, strerror=strerror):
            return f'main process {pid}: cannot read {path} ({strerror})'
        case LiveEnvironEmpty(pid=pid, path=path):
            return f'main process {pid}: {path} holds no assignments'


@dataclass(frozen=True)
class FactDifference:
    fact: str
    daemon: object
    shell: object


@dataclass(frozen=True)
class Reference:
    """The workstation's facts under the daemon's environment, which rows judge against, and under this shell's."""

    daemon_source: str
    daemon: EnvironmentFacts
    shell: EnvironmentFacts

    def differences(self) -> list[FactDifference]:
        pairs = ((field.name, getattr(self.daemon, field.name), getattr(self.shell, field.name))
                 for field in dataclasses.fields(EnvironmentFacts))
        return [FactDifference(name, daemon, shell) for name, daemon, shell in pairs if daemon != shell]


def observe_reference(daemon: DaemonEnvironment, shell_environ: Mapping[str, str]) -> Reference:
    return Reference(daemon.source, observe_environment(daemon.environ), observe_environment(shell_environ))


def difference_lines(reference: Reference) -> list[str]:
    """Nothing when the daemon and this shell agree; else a header and one line per differing fact."""
    differences = reference.differences()
    if not differences:
        return []
    header = (f'reference: rows judge against the daemon environment ({reference.daemon_source}); '
              'this shell differs:')
    return [header, *(f'  {d.fact}: daemon {d.daemon!r}, this shell {d.shell!r}' for d in differences)]
