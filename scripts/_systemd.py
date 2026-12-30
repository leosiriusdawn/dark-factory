"""The watchdogs' boundary with the systemd user manager.

Every ``systemctl``, ``systemd-run`` and ``systemd-cat`` call that
scripts/orchestrator-watchdog.py and scripts/dashboard-watchdog.py make
themselves goes through this module: ``Systemd`` reads and actuates units,
``JournalLog`` writes the journal. Both take an injected ``Runner``, so tests
drive them over canned ``RunResult`` values.

One exception remains, in the orchestrator watchdog's process:
scripts/_triage_watchdog.py::register_audit_unit and ::_unit_active keep their
own ``systemd-run`` registration and ``is-active`` probe, and its in-flight
states include ``deactivating``, which ``IN_FLIGHT_ACTIVE_STATES`` leaves out.
A change to the registration wording or the in-flight rule here does not
reach it.

Uniform failure rule: a failed call logs one warning naming its argv, exit code,
failure and captured stderr, then returns the method's fail-safe value. No
method raises. The contract is C3 in
plans/review-all-s24-fleet-watchdog-and-redeploy-coordination-prd.md.

Stdlib only, and imports no scripts/ sibling, so any scripts/ module can import
it downward.
"""
from __future__ import annotations

import contextlib
import subprocess
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Protocol

SHOW_TIMEOUT_SECS = 5
LIST_TIMEOUT_SECS = 5
IS_ENABLED_TIMEOUT_SECS = 5
IS_ACTIVE_TIMEOUT_SECS = 5
RESET_FAILED_TIMEOUT_SECS = 10
RESTART_TIMEOUT_SECS = 45
SYSTEMD_RUN_TIMEOUT_SECS = 10
SYSTEMD_CAT_TIMEOUT_SECS = 5

_NEVER_HAPPENED = frozenset({"", "0", "@0"})

# systemd's ActiveState values meaning "this unit has not finished yet".
IN_FLIGHT_ACTIVE_STATES = frozenset({"active", "activating", "reloading"})


@dataclass(frozen=True)
class RunResult:
    """One child process's outcome. ``rc`` is None when it timed out or never ran."""

    rc: int | None
    stdout: str
    stderr: str
    failure: str | None


class Runner(Protocol):
    def __call__(
        self, argv: Sequence[str], timeout: float, *, stdin: str | None = None
    ) -> RunResult: ...


def default_runner(
    argv: Sequence[str], timeout: float, *, stdin: str | None = None
) -> RunResult:
    """Run *argv* bounded by *timeout*; every exception becomes ``RunResult.failure``."""
    try:
        completed = subprocess.run(
            list(argv),
            input=stdin,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired:
        return RunResult(rc=None, stdout="", stderr="", failure="timeout")
    except FileNotFoundError:
        return RunResult(rc=None, stdout="", stderr="", failure="not-found")
    except Exception as exc:
        return RunResult(
            rc=None, stdout="", stderr="", failure=f"{type(exc).__name__}: {exc}"
        )
    return RunResult(
        rc=completed.returncode,
        stdout=completed.stdout or "",
        stderr=completed.stderr or "",
        failure=None,
    )


def _describe_result(result: RunResult) -> str:
    stderr = result.stderr.strip() or "<no stderr captured>"
    return f"rc={result.rc}, failure={result.failure}: {stderr}"


def _describe_failure(argv: Sequence[str], result: RunResult) -> str:
    return f"{' '.join(argv)} failed ({_describe_result(result)})"


def _parse_properties(stdout: str) -> Mapping[str, tuple[str, ...]]:
    values: dict[str, list[str]] = {}
    for line in stdout.splitlines():
        key, sep, value = line.partition("=")
        if sep:
            values.setdefault(key, []).append(value)
    return MappingProxyType({key: tuple(found) for key, found in values.items()})


def _parse_count(value: str) -> int | None:
    return int(value) if value.isdecimal() else None


@dataclass(frozen=True)
class UnitShow:
    """The properties one ``systemctl show`` call printed for *unit*.

    ``props`` keeps every value of a repeated key in order. The scalar
    accessors return None for a prop that is absent, blank, repeated, never
    happened or unparseable.
    """

    unit: str
    props: Mapping[str, tuple[str, ...]]

    def values(self, prop: str) -> tuple[str, ...]:
        return self.props.get(prop, ())

    def text(self, prop: str) -> str | None:
        found = self.values(prop)
        if len(found) != 1:
            return None
        return found[0].strip() or None

    def integer(self, prop: str) -> int | None:
        value = self.text(prop)
        return None if value is None else _parse_count(value)

    def epoch(self, prop: str) -> int | None:
        value = self.text(prop)
        if value is None or value in _NEVER_HAPPENED:
            return None
        return _parse_count(value.removeprefix("@"))

    def monotonic_secs(self, prop: str) -> float | None:
        micros = self.integer(prop)
        return micros / 1_000_000 if micros else None


@dataclass(frozen=True)
class SocketUnit:
    socket: str
    service: str
    port: int


def _activation_sibling(unit: str) -> str:
    """The other unit of a socket-activation pair, which shares *unit*'s stem: ``x.service`` <-> ``x.socket``."""
    if unit.endswith(".service"):
        return unit.removesuffix(".service") + ".socket"
    return unit.removesuffix(".socket") + ".service"


def _listen_port(listen: str) -> int | None:
    """The port of one ``Listen`` value such as ``127.0.0.1:8100 (Stream)``."""
    address = listen.strip().partition(" ")[0]
    _, colon, port = address.rpartition(":")
    return _parse_count(port) if colon else None


class Phase(StrEnum):
    RESET_FAILED = "reset-failed"
    RESTART = "restart"


@dataclass(frozen=True)
class ReviveOutcome:
    """What one ``Systemd.revive`` observed of its two phases."""

    unit: str
    timed_out: tuple[Phase, ...]
    failed: tuple[Phase, ...]

    @property
    def clean(self) -> bool:
        return not self.timed_out and not self.failed

    def describe(self) -> str:
        """The revive's closing journal line.

        A timed-out or failed ``systemctl`` says nothing about what systemd did,
        so an unclean revive never reads as an unqualified success.
        """
        if self.clean:
            return f"{self.unit} restart issued"
        observed = [
            f"{', '.join(phases)} {verdict}"
            for phases, verdict in ((self.timed_out, "timed out"), (self.failed, "failed"))
            if phases
        ]
        return (
            f"{self.unit} restart issued, but systemctl phase(s) "
            f"{' and '.join(observed)}; unit state unconfirmed"
        )


class Registration(StrEnum):
    REGISTERED = "registered"
    ALREADY_RUNNING = "already-running"
    FAILED = "failed"


@dataclass(frozen=True)
class TransientOutcome:
    """What one ``Systemd.register_transient`` call did.

    *detail* is systemd-run's banner when registered, its stderr when the unit
    was already running, and its exit code, failure and stderr when it failed.
    """

    unit: str
    registration: Registration
    detail: str


_NO_SETENV: Mapping[str, str] = MappingProxyType({})


class Systemd:
    """``systemctl --user`` and ``systemd-run --user``, each call bounded and fail-safe.

    *warn* receives one line per failed call and nothing else.
    """

    def __init__(
        self, *, run: Runner = default_runner, warn: Callable[[str], None]
    ) -> None:
        self._run = run
        self._warn = warn

    def _succeeded(self, argv: Sequence[str], timeout: float) -> RunResult | None:
        """The result of a call whose non-zero exit is a failure."""
        result = self._run(argv, timeout)
        if result.rc == 0:
            return result
        self._warn(_describe_failure(argv, result))
        return None

    def _answered(self, argv: Sequence[str], timeout: float) -> RunResult | None:
        """The result of a predicate call, whose exit code is systemd's answer."""
        result = self._run(argv, timeout)
        if result.rc is not None:
            return result
        self._warn(_describe_failure(argv, result))
        return None

    def _unit_names(self, argv: Sequence[str]) -> tuple[str, ...]:
        result = self._succeeded(argv, LIST_TIMEOUT_SECS)
        if result is None:
            return ()
        return tuple(fields[0] for line in result.stdout.splitlines() if (fields := line.split()))

    def show(self, unit: str, *props: str) -> UnitShow | None:
        argv = ["systemctl", "--user", "show", unit, "--timestamp=unix"]
        for prop in props:
            argv += ["-p", prop]
        result = self._succeeded(argv, SHOW_TIMEOUT_SECS)
        if result is None:
            return None
        return UnitShow(unit=unit, props=_parse_properties(result.stdout))

    def running_units(self, glob: str) -> tuple[str, ...]:
        return self._unit_names(
            ["systemctl", "--user", "list-units", glob, "--state=running", "--no-legend", "--plain"]
        )

    def installed_sockets(self, glob: str) -> tuple[SocketUnit, ...]:
        """Each installed socket matching *glob* with its one numeric ``Listen`` port.

        A socket with no, several or a non-numeric ``Listen`` port is refused by
        name and the rest are kept.
        """
        sockets: list[SocketUnit] = []
        for socket in self._unit_names(
            ["systemctl", "--user", "list-unit-files", glob, "--no-legend", "--plain"]
        ):
            show = self.show(socket, "Listen")
            if show is None:
                continue
            listens = show.values("Listen")
            port = _listen_port(listens[0]) if len(listens) == 1 else None
            if port is None:
                self._warn(
                    f"{socket} refused: expected exactly one numeric Listen port, "
                    f"systemd reports {list(listens)!r}"
                )
                continue
            sockets.append(
                SocketUnit(socket=socket, service=_activation_sibling(socket), port=port)
            )
        return tuple(sockets)

    def _is_loaded(self, unit: str) -> bool:
        """True iff systemd reports *unit*'s ``LoadState`` as ``loaded``; a probe that cannot run is False."""
        show = self.show(unit, "LoadState")
        return show is not None and show.text("LoadState") == "loaded"

    def is_enabled(self, unit: str) -> bool:
        """``is-enabled`` exits 0 for enabled, static and alias units; a probe that cannot run is False."""
        result = self._answered(
            ["systemctl", "--user", "is-enabled", "--quiet", unit], IS_ENABLED_TIMEOUT_SECS
        )
        return result is not None and result.rc == 0

    def is_in_flight(self, unit: str) -> bool:
        """True iff *unit*'s ActiveState says it has not finished; a probe that cannot run is False.

        Reads the printed state, not the exit code: ``is-active`` exits non-zero
        for a unit still activating.
        """
        result = self._answered(["systemctl", "--user", "is-active", unit], IS_ACTIVE_TIMEOUT_SECS)
        return result is not None and result.stdout.strip() in IN_FLIGHT_ACTIVE_STATES

    def revive(self, unit: str, *, no_block: bool, reset_socket: bool) -> ReviveOutcome:
        """``reset-failed`` then ``restart`` *unit*; never ``stop``.

        Stopping a socket-activated service stops its socket too, so every
        client would see refused connections for the whole restart. Both phases
        always run, each bounded; the outcome names any phase that timed out or
        did not succeed. With *no_block* the restart returns once queued, so the
        unit may still be starting.

        With *reset_socket*, ``reset-failed`` also names *unit*'s socket, but
        only when systemd reports it loaded: ``reset-failed`` exits non-zero for
        a socket that is not installed, which would mark a clean revive failed.
        """
        socket = _activation_sibling(unit)
        resets_socket = reset_socket and self._is_loaded(socket)
        reset = [unit, socket] if resets_socket else [unit]
        restart = ["--no-block", unit] if no_block else [unit]
        phases = (
            (Phase.RESET_FAILED, ["systemctl", "--user", "reset-failed", *reset], RESET_FAILED_TIMEOUT_SECS),
            (Phase.RESTART, ["systemctl", "--user", "restart", *restart], RESTART_TIMEOUT_SECS),
        )
        timed_out: list[Phase] = []
        failed: list[Phase] = []
        for phase, argv, timeout in phases:
            result = self._run(argv, timeout)
            if result.rc == 0:
                continue
            self._warn(_describe_failure(argv, result))
            (timed_out if result.failure == "timeout" else failed).append(phase)
        return ReviveOutcome(unit=unit, timed_out=tuple(timed_out), failed=tuple(failed))

    def register_transient(
        self, unit: str, argv: Sequence[str], *, setenv: Mapping[str, str] = _NO_SETENV
    ) -> TransientOutcome:
        """Register *argv* as the detached transient *unit*, collected once it exits.

        systemd-run exits 1 for a name collision and a real failure alike, so a
        non-zero exit asks ``is_in_flight`` which it was. A unit already in
        flight is the benign overlap of two ticks, not a failure.
        """
        registration = [
            "systemd-run",
            "--user",
            "--collect",
            "--no-block",
            *(f"--setenv={key}={value}" for key, value in setenv.items()),
            f"--unit={unit}",
            *argv,
        ]
        result = self._run(registration, SYSTEMD_RUN_TIMEOUT_SECS)
        if result.rc == 0:
            return TransientOutcome(unit, Registration.REGISTERED, result.stderr.strip())
        if result.rc is not None and self.is_in_flight(unit):
            return TransientOutcome(unit, Registration.ALREADY_RUNNING, result.stderr.strip())
        self._warn(_describe_failure(registration, result))
        return TransientOutcome(unit, Registration.FAILED, _describe_result(result))


class JournalLog:
    """Lines to the systemd journal under one tag, via ``systemd-cat -t <tag>``.

    Bounded, because a oneshot watchdog has no start timeout by default: a
    ``systemd-cat`` blocked on a stuck journald would hang the tick, and the
    timer measured from the last activation would never fire again. When
    ``systemd-cat`` cannot deliver, the line goes to stderr, which the watchdog
    units also route to the journal. Never raises from either route, so a call
    site inside an ``except`` block cannot be aborted by its own logging.
    """

    def __init__(self, tag: str, *, run: Runner = default_runner) -> None:
        self._tag = tag
        self._run = run

    def __call__(self, line: str) -> None:
        result = self._run(["systemd-cat", "-t", self._tag], SYSTEMD_CAT_TIMEOUT_SECS, stdin=line)
        if result.rc == 0:
            return
        with contextlib.suppress(OSError, ValueError):
            print(
                f"{self._tag}: {line} [systemd-cat unusable: {_describe_result(result)}]",
                file=sys.stderr,
            )

    def warning(self, line: str) -> None:
        self(f"WARNING: {line}")
