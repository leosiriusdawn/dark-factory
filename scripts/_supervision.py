"""The supervision engine: one liveness pass and one staleness pass over a frozen TierSpec and an injected Host.

Pure policy. Every observation and action goes through the Host the caller
passes; this module reads no clock, file, process or environment of its own.
The contract is C4 in
plans/review-all-s24-fleet-watchdog-and-redeploy-coordination-prd.md.
"""
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from enum import StrEnum
from functools import partial
from types import MappingProxyType
from typing import Protocol, TextIO, TypeVar
from urllib.parse import urlsplit

import _checkout as _checkout
from _systemd import Registration, ReviveOutcome, SocketUnit, TransientOutcome, UnitShow
from _watchdog_crash_loop import (
    RESTART_STATUS_PROPS,
    CrashLoopAlarm,
    UnitRestartHistory,
    mark_page_landed,
    observe_unit,
    restart_status,
)
from _watchdog_state import min_interval_remaining_secs
from _watched_module_removals import ModuleRemovals
from shared.fleet_coordination import (
    HEARTBEAT_DIR,
    FleetFile,
    Lease,
    LeaseReading,
    LeaseState,
    Tier,
    describe,
)

SKIP_LOG_INTERVAL_SECS = 1800
LEASE_OVERRUN_PAGE_INTERVAL_SECS = 3600
LEASE_OVERRUN_AGENT_ROLE = "orchestrator-watchdog"
PAGE_SEVERITY = "critical"
PAGE_CATEGORY = "infra_issue"

_START_MONOTONIC = "ExecMainStartTimestampMonotonic"


def _frozen(mapping: Mapping[str, object]) -> Mapping[str, object]:
    return MappingProxyType(dict(mapping))


_EMPTY: Mapping = MappingProxyType({})


@dataclass(frozen=True)
class StaticUnits:
    units: tuple[str, ...]


@dataclass(frozen=True)
class InstalledSockets:
    glob: str

    def __post_init__(self) -> None:
        if not self.glob.endswith(".socket"):
            raise ValueError(f"InstalledSockets glob {self.glob!r} must end in .socket")

    @property
    def service_glob(self) -> str:
        return self.glob.removesuffix(".socket") + ".service"


UnitSource = StaticUnits | InstalledSockets


class StartProperty(StrEnum):
    EXEC_MAIN_START = "ExecMainStartTimestamp"
    ACTIVE_ENTER = "ActiveEnterTimestamp"


@dataclass(frozen=True)
class PortAndActiveState:
    """The unit's installed socket port down is 'port-down'; a DEAD_ACTIVE_STATES ActiveState behind a listening port is 'unit-dead'."""


@dataclass(frozen=True)
class PortAndHttp:
    """Port down is 'port-down'; any HTTP response, 503 included, is healthy; no response is 'wedged'."""

    url: str
    timeout_secs: float

    @property
    def port(self) -> int:
        port = urlsplit(self.url).port
        if port is None:
            raise ValueError(f"PortAndHttp url {self.url!r} names no port")
        return port


@dataclass(frozen=True)
class HttpOk:
    """Only a 200 within the timeout is healthy; any other answer, or none, is 'not-ok'."""

    url: str
    timeout_secs: float


Probe = PortAndActiveState | PortAndHttp | HttpOk


@dataclass(frozen=True)
class Streak:
    """Consecutive failing checks before a revive; max_age_secs is the longest gap between them, 0 for none."""

    threshold: int
    max_age_secs: int

    def __post_init__(self) -> None:
        if self.threshold < 1:
            raise ValueError(f"Streak threshold must be at least 1, got {self.threshold}")


@dataclass(frozen=True)
class ReviveCap:
    min_interval_secs: int


@dataclass(frozen=True)
class StormEscape:
    """max_revives revives inside window_secs open an episode that pages; with stop_reviving it also halts revives until a healthy check."""

    max_revives: int
    window_secs: int
    stop_reviving: bool
    page_sentinel: str
    agent_role: str

    def __post_init__(self) -> None:
        if self.max_revives < 1:
            raise ValueError(f"StormEscape max_revives must be at least 1, got {self.max_revives}")
        if self.window_secs < 1:
            raise ValueError(f"StormEscape window_secs must be at least 1, got {self.window_secs}")

    def unreachable_under(self, cap: ReviveCap | None) -> str | None:
        """Why this ceiling could never open under *cap*, or None when it can.

        The episode opens only while the window still holds the first of
        max_revives revives, and the cap spaces them at least its interval apart.
        """
        if cap is None or cap.min_interval_secs <= 0:
            return None
        span = (self.max_revives - 1) * cap.min_interval_secs
        if span < self.window_secs:
            return None
        return (
            f"storm escape {self.page_sentinel} could never open: {self.max_revives} revives "
            f"at least the {cap.min_interval_secs}s revive cap apart span {span}s, which does "
            f"not fit inside its {self.window_secs}s window"
        )


@dataclass(frozen=True)
class HeartbeatProbe:
    """The fleet heartbeat as a wedge signal behind a healthy probe.

    A heartbeat older than max_age_secs on *streak* consecutive checks revives
    the unit and files one escalation, sentinel escalation_prefix + unit.
    """

    max_age_secs: int
    streak: int
    escalation_prefix: str
    agent_role: str

    def __post_init__(self) -> None:
        if self.max_age_secs < 1:
            raise ValueError(
                f"HeartbeatProbe max_age_secs must be at least 1, got {self.max_age_secs}"
            )
        if self.streak < 1:
            raise ValueError(f"HeartbeatProbe streak must be at least 1, got {self.streak}")


@dataclass(frozen=True)
class CrashLoopPolicy:
    """The crash-loop rule's knobs and the identity its page is filed under."""

    count: int
    window_secs: int
    page_sentinel: str
    agent_role: str
    severity: str
    category: str


@dataclass(frozen=True)
class Revive:
    no_block: bool
    reset_socket: bool


@dataclass(frozen=True)
class LivenessPolicy:
    probe: Probe
    streak: Streak
    revive: Revive
    revive_cap: ReviveCap | None = None
    storm_escape: StormEscape | None = None
    crash_loop: CrashLoopPolicy | None = None
    wedge_signal: HeartbeatProbe | None = None

    def __post_init__(self) -> None:
        if self.storm_escape is not None:
            unreachable = self.storm_escape.unreachable_under(self.revive_cap)
            if unreachable is not None:
                raise ValueError(unreachable)


@dataclass(frozen=True)
class Redeploy:
    transient_unit: str
    argv: tuple[str, ...]
    setenv: Mapping[str, str] = _EMPTY

    def __post_init__(self) -> None:
        object.__setattr__(self, "setenv", _frozen(self.setenv))


@dataclass(frozen=True)
class RemovalWaiver:
    watched_paths: tuple[str, ...]
    grace_secs: int


@dataclass(frozen=True)
class RemovalProbe:
    """What a module-removal probe found; *warnings* are its failures, which the pass journals."""

    removals: ModuleRemovals | None
    warnings: tuple[str, ...] = ()


@dataclass(frozen=True)
class StalenessPolicy:
    start_property: StartProperty
    watched_paths: tuple[str, ...]
    clock: FleetFile
    min_interval_secs: int
    head_start_secs: int
    redeploy: Redeploy
    removal_waiver: RemovalWaiver | None = None


@dataclass(frozen=True)
class TierSpec:
    """One supervised tier: which units, how they are probed and revived, and when they are redeployed.

    A policy left None is a gate the passes skip. The invariants the passes
    keep (I5 liveness is not a deploy, I6 no state outlives a tick but the
    tier's own, I7 report mutates nothing) are stated in OPERATIONS.md §8
    "Supervision invariants".
    """

    name: str
    units: UnitSource
    startup_grace_secs: int
    state_file: FleetFile
    lease_tier: Tier | None
    liveness: LivenessPolicy | None
    staleness: StalenessPolicy | None


class UnitOutcome(StrEnum):
    SKIPPED_DISABLED = "skipped-disabled"
    IN_GRACE = "in-grace"
    LEASED = "leased"
    HEALTHY = "healthy"
    STREAK_PENDING = "streak-pending"
    CAPPED = "capped"
    ESCAPE_OPEN = "escape-open"
    CRASH_LOOP_PAGED = "crash-loop-paged"
    REVIVED = "revived"
    ERROR = "error"


QUIET_OUTCOMES: frozenset[UnitOutcome] = frozenset(
    {
        UnitOutcome.HEALTHY,
        UnitOutcome.SKIPPED_DISABLED,
        UnitOutcome.IN_GRACE,
        UnitOutcome.CRASH_LOOP_PAGED,
    }
)


class Gate(StrEnum):
    """Every gate a pass can stop at; journal lines carry the value."""

    SPEC = "spec"
    STATE = "state"
    CRASH_LOOP = "crash-loop"
    ENABLED = "enabled"
    STARTUP_GRACE = "startup-grace"
    LEASE = "lease"
    PROBE = "probe"
    HEARTBEAT = "heartbeat"
    STREAK = "streak"
    STORM_ESCAPE = "storm-escape"
    REVIVE_CAP = "revive-cap"
    REVIVE = "revive"
    LEASE_OVERRUN = "lease-overrun"
    MIN_INTERVAL = "min-interval"
    HEAD_START = "head-start"
    REMOVAL_WAIVER = "removal-waiver"
    COMMIT = "commit"
    UNITS = "units"
    RECHECK = "recheck"
    DELEGATE = "delegate"


@dataclass(frozen=True)
class UnitDecision:
    tier: str
    unit: str
    kind: UnitOutcome
    gate: Gate
    detail: str


class StalenessOutcome(StrEnum):
    MIN_INTERVAL = "min-interval"
    HEAD_START = "head-start"
    LEASED = "leased"
    NO_COMMIT = "no-commit"
    FRESH = "fresh"
    RECHECK_HELD = "recheck-held"
    DELEGATED = "delegated"
    DELEGATE_FAILED = "delegate-failed"
    ERROR = "error"


QUIET_STALENESS: frozenset[StalenessOutcome] = frozenset(
    {
        StalenessOutcome.MIN_INTERVAL,
        StalenessOutcome.HEAD_START,
        StalenessOutcome.NO_COMMIT,
        StalenessOutcome.FRESH,
    }
)

class _QuietLine(StrEnum):
    CRASH_LOOP_HELD = "crash-loop-held"
    REMOVAL_PROBE_WARNING = "removal-probe-warning"
    HEARTBEAT_ABSENT = "heartbeat-absent"


_BUCKETED: frozenset[str] = frozenset(
    {
        UnitOutcome.IN_GRACE,
        UnitOutcome.CRASH_LOOP_PAGED,
        StalenessOutcome.MIN_INTERVAL,
        StalenessOutcome.HEAD_START,
        _QuietLine.CRASH_LOOP_HELD,
        _QuietLine.REMOVAL_PROBE_WARNING,
        _QuietLine.HEARTBEAT_ABSENT,
    }
)


@dataclass(frozen=True)
class TierDecision:
    tier: str
    kind: StalenessOutcome
    stale_units: tuple[str, ...]
    waived: bool
    detail: str


@dataclass(frozen=True)
class Page:
    """One escalation page; the real host turns it into an ``escalation submit`` call."""

    sentinel: str
    severity: str
    category: str
    agent_role: str
    summary: str
    detail: str


@dataclass(frozen=True)
class UnitState:
    """One unit's evidence between ticks.

    *streak_instance* is the instance (ExecMainStartTimestampMonotonic, µs)
    the streak was counted against; *streak_updated* is the epoch of its
    latest failing check; *heartbeat_streak* counts the consecutive checks
    whose heartbeat was stale; *last_revive* is the revive cap's clock;
    *quiet_logged* maps a bucketed outcome to the epoch it was last journaled;
    *restart_history* is the crash-loop gate's NRestarts samples and page epochs;
    *revive_epochs* are the storm escape's revives, *escape_open* whether its
    episode is open, and *last_page* maps a page sentinel to its last attempt.
    """

    streak: int = 0
    streak_instance: int | None = None
    streak_updated: float | None = None
    last_revive: float | None = None
    quiet_logged: Mapping[str, float] = _EMPTY
    restart_history: UnitRestartHistory = UnitRestartHistory()
    revive_epochs: tuple[float, ...] = ()
    escape_open: bool = False
    last_page: Mapping[str, float] = _EMPTY
    heartbeat_streak: int = 0

    def __post_init__(self) -> None:
        object.__setattr__(self, "quiet_logged", _frozen(self.quiet_logged))
        object.__setattr__(self, "revive_epochs", tuple(self.revive_epochs))
        object.__setattr__(self, "last_page", _frozen(self.last_page))


@dataclass(frozen=True)
class TierState:
    """A tier's evidence between ticks: per-unit state, tier page epochs and tier quiet-log epochs."""

    units: Mapping[str, UnitState] = _EMPTY
    last_page: Mapping[str, float] = _EMPTY
    quiet_logged: Mapping[str, float] = _EMPTY

    def __post_init__(self) -> None:
        for name in ("units", "last_page", "quiet_logged"):
            object.__setattr__(self, name, _frozen(getattr(self, name)))

    @classmethod
    def empty(cls) -> TierState:
        return cls()


class SystemdPort(Protocol):
    def show(self, unit: str, *props: str) -> UnitShow | None: ...
    def running_units(self, glob: str) -> tuple[str, ...]: ...
    def installed_sockets(self, glob: str) -> tuple[SocketUnit, ...]: ...
    def is_enabled(self, unit: str) -> bool: ...
    def is_in_flight(self, unit: str) -> bool: ...
    def revive(self, unit: str, *, no_block: bool, reset_socket: bool) -> ReviveOutcome: ...
    def register_transient(
        self, unit: str, argv: Sequence[str], *, setenv: Mapping[str, str] = ...
    ) -> TransientOutcome: ...


class Host(Protocol):
    @property
    def systemd(self) -> SystemdPort: ...
    def port_listening(self, port: int) -> bool | None: ...
    def http_status(self, url: str, timeout_secs: float) -> int | None: ...
    def heartbeat_epoch(self, unit: str) -> float | None: ...
    def newest_commit_epoch(self, paths: Sequence[str]) -> int | None: ...
    def removed_modules_since(self, epoch: float, paths: Sequence[str]) -> RemovalProbe: ...
    def now(self) -> float: ...
    def monotonic(self) -> float: ...
    def read_clock(self, file: FleetFile) -> float | None: ...
    def read_state(self, spec: TierSpec) -> TierState: ...
    def write_state(self, spec: TierSpec, state: TierState) -> bool: ...
    def lease_reading(self, tier: Tier) -> LeaseReading: ...
    def file_page(self, page: Page) -> bool: ...
    def log(self, line: str) -> None: ...
    def warning(self, line: str) -> None: ...


def unsupported(spec: TierSpec) -> tuple[str, ...]:
    """The spec elements this engine cannot honour yet; a pass over such a spec acts on nothing."""
    found: list[str] = []
    if spec.liveness is not None:
        probe = spec.liveness.probe
        if isinstance(probe, PortAndActiveState) and isinstance(spec.units, StaticUnits):
            found.append("PortAndActiveState over StaticUnits, which carry no socket port")
    return tuple(found)


def _refusal_detail(refused: tuple[str, ...]) -> str:
    return f"this engine does not implement {', '.join(refused)}; acting on nothing"


def render_unit_decision(decision: UnitDecision) -> str:
    return (
        f"{decision.tier}: {decision.unit} {decision.kind.value} "
        f"at gate {decision.gate}: {decision.detail}"
    )


def render_tier_decision(decision: TierDecision) -> str:
    stale = f" [stale: {' '.join(decision.stale_units)}]" if decision.stale_units else ""
    waived = " [clock gates waived]" if decision.waived else ""
    return f"{decision.tier}: staleness {decision.kind.value}: {decision.detail}{stale}{waived}"


def _journal_due(
    kind: StrEnum, quiet: frozenset, quiet_logged: Mapping[str, float], now: float,
    *, forced: bool = False,
) -> tuple[bool, Mapping[str, float]]:
    """Whether *kind* is journaled this tick, and the quiet-log epochs after the decision.

    *forced* journals a bucketed kind inside its interval and restarts the interval.
    """
    if kind not in quiet:
        return True, quiet_logged
    if kind not in _BUCKETED:
        return False, quiet_logged
    last = quiet_logged.get(kind.value)
    if not forced and last is not None and now - last < SKIP_LOG_INTERVAL_SECS:
        return False, quiet_logged
    return True, {**quiet_logged, kind.value: now}


@dataclass(frozen=True)
class UnitTarget:
    """One unit a pass checks; *port* is its installed socket's listen port, None for a static unit."""

    unit: str
    port: int | None = None


def _declared_names(spec: TierSpec) -> tuple[str, ...]:
    """What a spec names without asking the host: its static units, or its socket glob."""
    if isinstance(spec.units, StaticUnits):
        return spec.units.units
    return (spec.units.glob,)


def _targets(spec: TierSpec, host: Host) -> tuple[UnitTarget, ...]:
    if isinstance(spec.units, StaticUnits):
        return tuple(UnitTarget(unit) for unit in spec.units.units)
    return tuple(
        UnitTarget(socket.service, socket.port)
        for socket in host.systemd.installed_sockets(spec.units.glob)
    )


def _staleness_units(spec: TierSpec, host: Host) -> tuple[str, ...]:
    """The units a staleness pass walks: every static unit, or the installed sockets' services that are running."""
    if isinstance(spec.units, StaticUnits):
        return spec.units.units
    running = set(host.systemd.running_units(spec.units.service_glob))
    return tuple(target.unit for target in _targets(spec, host) if target.unit in running)


def _warn_if_none_installed(spec: TierSpec, host: Host, targets: tuple[UnitTarget, ...]) -> None:
    """One WARNING when a socket glob matched nothing, which is also how a failed enumeration arrives."""
    if isinstance(spec.units, InstalledSockets) and not targets:
        host.warning(
            f"{spec.name}: no installed socket matches {spec.units.glob}, so its "
            "liveness pass supervises no unit this tick"
        )


DEAD_ACTIVE_STATES: frozenset[str] = frozenset({"inactive", "failed"})


class Verdict(StrEnum):
    HEALTHY = "healthy"
    WEDGED = "wedged"
    PORT_DOWN = "port-down"
    UNIT_DEAD = "unit-dead"
    NOT_OK = "not-ok"


@dataclass(frozen=True)
class ProbeReading:
    """A probe's verdict and the values it compared; PortAndHttp's evidence is empty."""

    verdict: Verdict
    evidence: str = ""


def read_probe(probe: Probe, target: UnitTarget, host: Host) -> ProbeReading:
    """A port probe that cannot run counts as up, and a down port short-circuits the second check."""
    if isinstance(probe, PortAndHttp):
        return _http_reading(probe, host)
    if isinstance(probe, PortAndActiveState):
        return _active_state_reading(target, host)
    if isinstance(probe, HttpOk):
        return _http_ok_reading(probe, host)
    raise TypeError(f"unsupported probe {type(probe).__name__}")


def _http_reading(probe: PortAndHttp, host: Host) -> ProbeReading:
    if host.port_listening(probe.port) is False:
        return ProbeReading(Verdict.PORT_DOWN)
    if host.http_status(probe.url, probe.timeout_secs) is None:
        return ProbeReading(Verdict.WEDGED)
    return ProbeReading(Verdict.HEALTHY)


def _http_ok_reading(probe: HttpOk, host: Host) -> ProbeReading:
    status = host.http_status(probe.url, probe.timeout_secs)
    if status == 200:
        return ProbeReading(Verdict.HEALTHY)
    if status is None:
        return ProbeReading(
            Verdict.NOT_OK, f"no HTTP response from {probe.url} within {probe.timeout_secs}s"
        )
    return ProbeReading(Verdict.NOT_OK, f"HTTP {status} from {probe.url}; only 200 is healthy")


def _active_state_reading(target: UnitTarget, host: Host) -> ProbeReading:
    port = _socket_port(target)
    if host.port_listening(port) is False:
        return ProbeReading(Verdict.PORT_DOWN, f"port {port} not listening")
    show = host.systemd.show(target.unit, "ActiveState")
    active_state = show.text("ActiveState") if show is not None else None
    if active_state in DEAD_ACTIVE_STATES:
        return ProbeReading(
            Verdict.UNIT_DEAD, f"ActiveState {active_state!r} while port {port} listens"
        )
    return ProbeReading(Verdict.HEALTHY)


def _socket_port(target: UnitTarget) -> int:
    if target.port is None:
        raise TypeError(f"{target.unit} has no installed socket port to probe")
    return target.port


def _instance_of(show: UnitShow | None) -> int | None:
    return (show.integer(_START_MONOTONIC) or None) if show is not None else None


def _continued_streak(streak: Streak, prior: UnitState, instance: int | None, now: float) -> int:
    if prior.streak <= 0 or prior.streak_updated is None:
        return 1
    if instance is not None and prior.streak_instance != instance:
        return 1
    if streak.max_age_secs > 0 and now - prior.streak_updated > streak.max_age_secs:
        return 1
    return prior.streak + 1


def _cleared(state: UnitState) -> UnitState:
    return replace(
        state, streak=0, streak_instance=None, streak_updated=None, heartbeat_streak=0
    )


def _heartbeat_age(host: Host, unit: str, show: UnitShow | None, now: float) -> float | None:
    """Seconds since the later of the unit's heartbeat stamp and its instance start; None without a stamp."""
    stamp = host.heartbeat_epoch(unit)
    if stamp is None:
        return None
    age = now - stamp
    started = show.monotonic_secs(_START_MONOTONIC) if show is not None else None
    if started is not None:
        age = min(age, max(0.0, host.monotonic() - started))
    return age


def _elapsed_in_startup_grace(show: UnitShow | None, spec: TierSpec, host: Host) -> float | None:
    """Seconds since the unit's instance started, while that is inside the tier's startup grace; else None."""
    started = show.monotonic_secs(_START_MONOTONIC) if show is not None else None
    if started is None:
        return None
    elapsed = max(0.0, host.monotonic() - started)
    return elapsed if elapsed < spec.startup_grace_secs else None


@dataclass(frozen=True)
class _ClockHold:
    age_secs: float
    remaining_secs: float


def _clock_hold(window_secs: int, stamped: float | None, now: float) -> _ClockHold | None:
    """How old a clock stamped at *stamped* is and how long it still holds a *window_secs* window; None once it does not."""
    if stamped is None:
        return None
    remaining = min_interval_remaining_secs(window_secs, lambda: stamped, now=now)
    return _ClockHold(now - stamped, remaining) if remaining > 0 else None


@dataclass(frozen=True)
class _StaleHeartbeat:
    """The wedge signal's evidence on the check that reached its streak."""

    probe: HeartbeatProbe
    age_secs: float
    streak: int


@dataclass(frozen=True)
class _UnitResult:
    decision: UnitDecision
    state: UnitState
    revive_attempted: bool
    page_attempted: bool


class _UnitCheck:
    """One unit's liveness evaluation: the gate it reaches, the state it leaves behind, and whether it revived or paged."""

    def __init__(
        self, spec: TierSpec, policy: LivenessPolicy, host: Host, target: UnitTarget,
        prior: UnitState, now: float, lease: _LeaseOnce,
    ) -> None:
        self.spec, self.policy, self.host = spec, policy, host
        self.target, self.unit = target, target.unit
        self.state, self.now, self.lease = prior, now, lease
        self.gate = Gate.ENABLED
        self.revive_attempted = False
        self.page_attempted = False

    def decision(self, kind: UnitOutcome, detail: str) -> UnitDecision:
        return UnitDecision(self.spec.name, self.unit, kind, self.gate, detail)

    def run(self) -> _UnitResult:
        try:
            decision = self._gates()
        except Exception as exc:
            decision = self.decision(UnitOutcome.ERROR, _exception_text(exc))
        return _UnitResult(decision, self.state, self.revive_attempted, self.page_attempted)

    def _gates(self) -> UnitDecision:
        crash_loop = self.policy.crash_loop
        if crash_loop is not None:
            held = self._crash_loop(crash_loop)
            if held is not None:
                return held
        self.gate = Gate.ENABLED
        if not self.host.systemd.is_enabled(self.unit):
            return self.decision(UnitOutcome.SKIPPED_DISABLED, "unit is not enabled")
        self.gate = Gate.STARTUP_GRACE
        show = self.host.systemd.show(self.unit, _START_MONOTONIC)
        elapsed = _elapsed_in_startup_grace(show, self.spec, self.host)
        if elapsed is not None:
            self.state = _cleared(self.state)
            return self.decision(
                UnitOutcome.IN_GRACE,
                f"started {elapsed:.0f}s ago, inside the {self.spec.startup_grace_secs}s "
                "startup grace; not probed",
            )
        self.gate = Gate.LEASE
        leased = self._leased()
        if leased is not None:
            return leased
        self.gate = Gate.PROBE
        reading = read_probe(self.policy.probe, self.target, self.host)
        if reading.verdict is not Verdict.HEALTHY:
            return self._unhealthy(reading, _instance_of(show))
        wedge = self.policy.wedge_signal
        if wedge is not None:
            self.gate = Gate.HEARTBEAT
            age = _heartbeat_age(self.host, self.unit, show, self.now)
            if age is None:
                self._warn_heartbeat_absent()
            elif age > wedge.max_age_secs:
                return self._wedged(wedge, age)
        self.state = _cleared(self.state)
        if self.state.escape_open:
            self._close_episode()
        return self.decision(UnitOutcome.HEALTHY, "probe answered")

    def _warn_heartbeat_absent(self) -> None:
        due, quiet_logged = _journal_due(
            _QuietLine.HEARTBEAT_ABSENT, _BUCKETED, self.state.quiet_logged, self.now
        )
        if not due:
            return
        self.state = replace(self.state, quiet_logged=quiet_logged)
        self.host.warning(
            f"{self.spec.name}: {self.unit} has no readable heartbeat file under "
            f"{HEARTBEAT_DIR.relpath} ({HEARTBEAT_DIR.env_var} overrides), so the wedge "
            "signal cannot judge it and reads it as not wedged; repeated at most once "
            f"per {SKIP_LOG_INTERVAL_SECS}s"
        )

    def _wedged(self, wedge: HeartbeatProbe, age: float) -> UnitDecision:
        """A stale heartbeat behind a healthy probe: its own streak, then the revive tail the dead path shares."""
        stale = f"heartbeat {age:.0f}s old, older than the {wedge.max_age_secs}s threshold"
        escape = self.policy.storm_escape
        if escape is not None and escape.stop_reviving and self.state.escape_open:
            return self._episode_held(escape, stale)
        count = self.state.heartbeat_streak + 1
        self.state = replace(_cleared(self.state), heartbeat_streak=count)
        observed = f"{stale}, heartbeat streak {count}/{wedge.streak}"
        if count < wedge.streak:
            return self.decision(UnitOutcome.STREAK_PENDING, f"{observed}; not reviving yet")
        return self._revive_path(observed, _StaleHeartbeat(wedge, age, count))

    def _close_episode(self) -> None:
        self.state = replace(self.state, escape_open=False)
        closed = UnitDecision(
            self.spec.name, self.unit, UnitOutcome.HEALTHY, Gate.STORM_ESCAPE,
            "probe answered; the storm escape episode is closed and revives may resume",
        )
        self.host.log(render_unit_decision(closed))

    def _crash_loop(self, policy: CrashLoopPolicy) -> UnitDecision | None:
        """Sample the restart status, page a crash loop, and hold a start-limit-hit unit down."""
        self.gate = Gate.CRASH_LOOP
        status = restart_status(self.host.systemd.show(self.unit, *RESTART_STATUS_PROPS))
        observed = observe_unit(
            self.unit, self.state.restart_history, status, now=self.now,
            alarm_count=policy.count, window_secs=policy.window_secs,
        )
        self.state = replace(self.state, restart_history=observed.history)
        sentinel = f"{policy.page_sentinel}{self.unit}"
        if observed.alarm is not None:
            self._page(policy, observed.alarm, sentinel)
        elif observed.held is not None:
            self._journal_held(observed.held, sentinel)
        if not status.start_limit_hit:
            return None
        return self.decision(
            UnitOutcome.CRASH_LOOP_PAGED,
            f"systemd reports Result={status.result}; leaving it down for a human "
            f"(crash-loop page {sentinel}); not running reset-failed or restart",
        )

    def _page(self, policy: CrashLoopPolicy, alarm: CrashLoopAlarm, sentinel: str) -> None:
        self.page_attempted = True
        filed = self.host.file_page(
            Page(
                sentinel=sentinel,
                severity=policy.severity,
                category=policy.category,
                agent_role=policy.agent_role,
                summary=alarm.summary(),
                detail=alarm.detail(),
            )
        )
        page = f"{self.spec.name}: {self.unit} crash-loop page {sentinel} ({alarm.kind})"
        if filed:
            history = mark_page_landed(self.state.restart_history, alarm)
            self.state = replace(self.state, restart_history=history)
            self.host.log(f"{page} filed")
            return
        self.host.log(
            f"{page} NOT filed; the next attempt is after the {alarm.window_secs}s window"
        )

    def _journal_held(self, held: CrashLoopAlarm, sentinel: str) -> None:
        due, quiet_logged = _journal_due(
            _QuietLine.CRASH_LOOP_HELD, _BUCKETED, self.state.quiet_logged, self.now
        )
        if not due:
            return
        self.state = replace(self.state, quiet_logged=quiet_logged)
        last = self.state.restart_history.last_escalation_epoch
        age = self.now - (self.now if last is None else last)
        self.host.log(
            f"{self.spec.name}: {self.unit} crash loop ({held.kind}): the last attempt at page "
            f"{sentinel} was {age:.0f}s ago, inside the {held.window_secs}s window; not re-filing"
        )

    def _leased(self) -> UnitDecision | None:
        reading = self.lease.reading()
        lease = _restarting_lease(reading, self.unit)
        if reading is None or lease is None:
            return None
        return self.decision(
            UnitOutcome.LEASED,
            f"an in-flight restart holds the {lease.tier.value} lease "
            f"({reading.state.value}: {describe(lease, now=self.now)}) and is "
            "restarting this unit; not probed",
        )

    def _unhealthy(self, reading: ProbeReading, instance: int | None) -> UnitDecision:
        escape = self.policy.storm_escape
        evidence = f" ({reading.evidence})" if reading.evidence else ""
        if escape is not None and escape.stop_reviving and self.state.escape_open:
            return self._episode_held(escape, f"verdict {reading.verdict.value}{evidence}")
        self.gate = Gate.STREAK
        threshold = self.policy.streak.threshold
        count = _continued_streak(self.policy.streak, self.state, instance, self.now)
        self.state = replace(
            self.state, streak=count, streak_instance=instance, streak_updated=self.now,
            heartbeat_streak=0,
        )
        observed = f"verdict {reading.verdict.value}{evidence}, streak {count}/{threshold}"
        if count < threshold:
            return self.decision(UnitOutcome.STREAK_PENDING, f"{observed}; not reviving yet")
        return self._revive_path(observed, None)

    def _revive_path(self, observed: str, wedge: _StaleHeartbeat | None) -> UnitDecision:
        """The tail both signals share: storm escape, revive cap, revive."""
        escape = self.policy.storm_escape
        if escape is not None:
            self.gate = Gate.STORM_ESCAPE
            opened = self._storm_escape(escape, observed)
            if opened is not None:
                return opened
        self.gate = Gate.REVIVE_CAP
        cap = self.policy.revive_cap
        if cap is not None:
            hold = _clock_hold(cap.min_interval_secs, self.state.last_revive, self.now)
            if hold is not None:
                return self.decision(
                    UnitOutcome.CAPPED,
                    f"{observed}; revives are capped to one per {cap.min_interval_secs}s, "
                    f"{hold.remaining_secs:.0f}s remain",
                )
        self.gate = Gate.REVIVE if wedge is None else Gate.HEARTBEAT
        revive = self.policy.revive
        try:
            outcome = self.host.systemd.revive(
                self.unit, no_block=revive.no_block, reset_socket=revive.reset_socket
            )
        except Exception as exc:
            self._settle_revive(
                wedge, f"systemctl raised {_exception_text(exc)}, so the restart is unconfirmed"
            )
            raise
        self._settle_revive(wedge, outcome.describe())
        return self.decision(UnitOutcome.REVIVED, f"{observed}; {outcome.describe()}")

    def _settle_revive(self, wedge: _StaleHeartbeat | None, revived: str) -> None:
        """Whether or not the revive raised: arm the cap, record the epoch, consume both streaks, file a wedge's escalation."""
        epochs = self.state.revive_epochs
        if self.policy.storm_escape is not None:
            epochs = (*epochs, self.now)
        self.state = replace(_cleared(self.state), last_revive=self.now, revive_epochs=epochs)
        self.revive_attempted = True
        if wedge is not None:
            self._escalate_wedge(wedge, revived)

    def _escalate_wedge(self, wedge: _StaleHeartbeat, revived: str) -> None:
        """File the wedge revive's one escalation; a failed filing is journaled and never raised."""
        page = _wedge_page(self.spec, self.policy, self.target, wedge, revived, self.now)
        try:
            filed = self.host.file_page(page)
            why = "`escalation submit` failed"
        except Exception as exc:
            filed, why = False, _exception_text(exc)
        label = f"{self.spec.name}: {self.unit} wedge escalation {page.sentinel}"
        self.host.log(f"{label} filed" if filed else f"{label} NOT filed ({why})")

    def _episode_held(self, escape: StormEscape, observed: str) -> UnitDecision:
        """An open stop_reviving episode: no streak is banked and nothing is revived."""
        self.gate = Gate.STORM_ESCAPE
        self.state = _cleared(self.state)
        last = self.state.last_page.get(escape.page_sentinel)
        paged = (
            "no page attempt is recorded" if last is None
            else f"page {escape.page_sentinel} was last attempted {_age(last, self.now)} ago"
        )
        return self.decision(
            UnitOutcome.ESCAPE_OPEN,
            f"{observed}; the storm escape episode is open ({paged}); not reviving until a "
            "healthy check closes it",
        )

    def _storm_escape(self, escape: StormEscape, observed: str) -> UnitDecision | None:
        """Open the episode once the window holds max_revives revives; the decision when it stops this revive, else None."""
        epochs = tuple(e for e in self.state.revive_epochs if self.now - e < escape.window_secs)
        self.state = replace(self.state, revive_epochs=epochs)
        if self.state.escape_open or len(epochs) < escape.max_revives:
            return None
        self.state = replace(self.state, escape_open=True)
        paged = self._page_escape(escape, len(epochs), observed)
        if not escape.stop_reviving:
            return None
        self.state = _cleared(self.state)
        return self.decision(
            UnitOutcome.ESCAPE_OPEN,
            f"{observed}; {len(epochs)} revives inside the {escape.window_secs}s window reach "
            f"the ceiling of {escape.max_revives}, so the storm escape episode opens and "
            f"nothing is revived until a healthy check closes it; page {escape.page_sentinel} {paged}",
        )

    def _page_escape(self, escape: StormEscape, count: int, observed: str) -> str:
        """Attempt the episode's page at most once per window, stamped on attempt; the outcome."""
        sentinel = escape.page_sentinel
        label = f"{self.spec.name}: {self.unit} storm-escape page {sentinel}"
        hold = _clock_hold(escape.window_secs, self.state.last_page.get(sentinel), self.now)
        if hold is not None:
            outcome = (
                f"held: last attempted {hold.age_secs:.0f}s ago, inside the "
                f"{escape.window_secs}s window"
            )
            self.host.log(f"{label} {outcome}; not re-filing")
            return outcome
        self.state = replace(self.state, last_page={**self.state.last_page, sentinel: self.now})
        self.page_attempted = True
        filed = self.host.file_page(
            _storm_escape_page(self.spec, self.policy, escape, self.target, count, observed)
        )
        outcome = (
            "filed" if filed
            else f"NOT filed; the next attempt is after the {escape.window_secs}s window"
        )
        self.host.log(f"{label} {outcome}")
        return outcome


def _wedge_page(
    spec: TierSpec, policy: LivenessPolicy, target: UnitTarget, wedge: _StaleHeartbeat,
    revived: str, now: float,
) -> Page:
    unit, probe = target.unit, wedge.probe
    age = f"{wedge.age_secs:.0f}s"
    last_alive = now - wedge.age_secs
    stale = (
        f"its fleet heartbeat was {age} old, older than the {probe.max_age_secs}s threshold, "
        f"on {wedge.streak} consecutive checks"
    )
    return Page(
        sentinel=f"{probe.escalation_prefix}{unit}",
        severity=PAGE_SEVERITY,
        category=PAGE_CATEGORY,
        agent_role=probe.agent_role,
        summary=(
            f"{spec.name} watchdog: {unit}'s event loop looks wedged ({stale}); "
            "the watchdog attempted a restart"
        ),
        detail=(
            f"The {spec.name} watchdog's liveness probe ({_probe_label(policy.probe, target)}) "
            f"answered, but {stale}, so {unit}'s event loop is taken to be wedged. Its last "
            f"sign of life was at epoch "
            f"{last_alive:.0f}. The restart: {revived}. A wedged loop cannot run its SIGTERM "
            "handler, so the restart ends in SIGKILL once the unit's stop timeout "
            "(TimeoutStopSec) expires, and its in-flight merge verifies and agent sessions die "
            f"with it. To see where the loop was stuck, read `journalctl --user -u {unit} "
            f"--since @{last_alive - 60:.0f} --until @{now:.0f}` and its 'loop_stall' lines, "
            "which carry the loop thread's stack. If that window holds no 'loop_stall' line, "
            "the loop was not wedged: look for 'merge heartbeat write failed' in the unit's "
            "journal, and if every unit escalated together, suspect the shared "
            f"{HEARTBEAT_DIR.relpath} write path ({HEARTBEAT_DIR.env_var} overrides it). "
            "OPERATIONS.md section 8, 'Fleet redeploy & watchdog', describes this escalation."
        ),
    )


def _storm_escape_page(
    spec: TierSpec, policy: LivenessPolicy, escape: StormEscape, target: UnitTarget,
    count: int, observed: str,
) -> Page:
    """*observed* is the evidence of the would-be revive the ceiling stopped: a dead verdict or a stale heartbeat."""
    unit = target.unit
    revives = (
        "revives stop until a healthy check" if escape.stop_reviving else "revives continue"
    )
    return Page(
        sentinel=escape.page_sentinel,
        severity=PAGE_SEVERITY,
        category=PAGE_CATEGORY,
        agent_role=escape.agent_role,
        summary=(
            f"{spec.name} watchdog: {unit} was revived {count} times inside "
            f"{escape.window_secs}s, reaching its storm-escape ceiling of "
            f"{escape.max_revives}; {revives}"
        ),
        detail=(
            f"The {spec.name} watchdog was about to revive {unit} again ({observed}; liveness "
            f"probe {_probe_label(policy.probe, target)}) after {count} revives inside "
            f"{escape.window_secs}s, which reaches the ceiling of "
            f"{escape.max_revives}. A storm escape episode is open, so {revives}; the episode "
            f"closes at the first healthy check. Read the unit's journal with "
            f"`journalctl --user -u {unit}`; the watchdog's state is in "
            f"{spec.state_file.relpath}."
        ),
    )


def _restarting_lease(reading: LeaseReading | None, unit: str) -> Lease | None:
    """The held lease whose in-flight restart names *unit* among its current units; else None."""
    if reading is None or not reading.held or reading.lease is None:
        return None
    return reading.lease if unit in reading.lease.current_units else None


class _LeaseOnce:
    """The tier's lease, read at most once per pass and only when a gate asks."""

    def __init__(self, spec: TierSpec, host: Host) -> None:
        self._spec, self._host = spec, host
        self._read = False
        self._reading: LeaseReading | None = None

    def reading(self) -> LeaseReading | None:
        if self._spec.lease_tier is None:
            return None
        if not self._read:
            self._reading = self._host.lease_reading(self._spec.lease_tier)
            self._read = True
        return self._reading


def _exception_text(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {exc}"


def _tier_wide_errors(
    spec: TierSpec, host: Host, gate: Gate, detail: str
) -> tuple[UnitDecision, ...]:
    errors = tuple(
        UnitDecision(spec.name, unit, UnitOutcome.ERROR, gate, detail)
        for unit in _declared_names(spec)
    )
    for error in errors:
        host.log(render_unit_decision(error))
    return errors


def liveness_pass(spec: TierSpec, host: Host) -> tuple[UnitDecision, ...]:
    """Probe each unit and revive one whose streak reached its threshold, outside its cap.

    Gate order per unit: the crash-loop sample and page when the policy has
    one (a start-limit-hit unit stops there), enabled, startup grace (resets
    both streaks), the held lease's current units, probe. A failing probe
    takes the dead path: an open stop_reviving storm escape (held before the
    streak advances), streak. A healthy probe under a wedge signal reads the
    heartbeat, aged from the later of its stamp and the instance start: a
    missing one is never stale (one WARNING per SKIP_LOG_INTERVAL_SECS), and a
    stale one takes the wedge path: an open stop_reviving storm escape, the
    heartbeat streak. Advancing either streak zeroes the other, and the first
    healthy check clears both and closes an open episode. Both paths then share
    the storm escape's opening and page, revive cap, revive. The cap clock and
    the storm escape's revive epoch are recorded, both streaks consumed and a
    wedge revive's escalation filed even when the revive raises. A state read
    that raises is an error at gate state for every unit, and a unit
    enumeration that raises is one error at gate units; both act on nothing.
    A socket enumeration that finds nothing journals one WARNING naming its glob.
    A unit a non-empty enumeration no longer lists keeps its state until every
    window the row reads that state over has passed, then it is forgotten.
    """
    policy = spec.liveness
    if policy is None:
        return ()
    refused = unsupported(spec)
    if refused:
        return _tier_wide_errors(spec, host, Gate.SPEC, _refusal_detail(refused))
    try:
        state = host.read_state(spec)
        now = host.now()
    except Exception as exc:
        return _tier_wide_errors(
            spec, host, Gate.STATE, f"{_exception_text(exc)}; acting on nothing"
        )
    try:
        targets = _targets(spec, host)
    except Exception as exc:
        return _tier_wide_errors(
            spec, host, Gate.UNITS, f"{_exception_text(exc)}; acting on nothing"
        )
    _warn_if_none_installed(spec, host, targets)
    lease = _LeaseOnce(spec, host)
    units = dict(state.units)
    decisions: list[UnitDecision] = []
    results: list[_UnitResult] = []
    for target in targets:
        unit = target.unit
        prior = units.get(unit, UnitState())
        result = _UnitCheck(spec, policy, host, target, prior, now, lease).run()
        due, quiet_logged = _journal_due(
            result.decision.kind, QUIET_OUTCOMES, result.state.quiet_logged, now,
            forced=result.page_attempted,
        )
        _keep(units, unit, replace(result.state, quiet_logged=quiet_logged))
        if due:
            host.log(render_unit_decision(result.decision))
        results.append(result)
        decisions.append(result.decision)
    if targets:
        _forget_unchecked(units, targets, _retention_secs(policy), now)
    if not _persisted(spec, host, state, replace(state, units=units)):
        _say_unarmed(spec, host, results)
    return tuple(decisions)


def _retention_secs(policy: LivenessPolicy) -> int:
    """The longest window over which any of the row's gates reads a unit's state."""
    windows = [SKIP_LOG_INTERVAL_SECS, policy.streak.max_age_secs]
    if policy.revive_cap is not None:
        windows.append(policy.revive_cap.min_interval_secs)
    if policy.crash_loop is not None:
        windows.append(policy.crash_loop.window_secs)
    if policy.storm_escape is not None:
        windows.append(policy.storm_escape.window_secs)
    return max(windows)


def _newest_epoch(state: UnitState) -> float | None:
    history = state.restart_history
    epochs = (
        state.streak_updated,
        state.last_revive,
        history.last_escalation_epoch,
        *state.quiet_logged.values(),
        *state.revive_epochs,
        *state.last_page.values(),
        *(epoch for epoch, _count in history.samples),
    )
    return max((epoch for epoch in epochs if epoch is not None), default=None)


def _forget_unchecked(
    units: dict[str, UnitState], targets: Sequence[UnitTarget], retention_secs: int, now: float
) -> None:
    """Drop the state of each unit this pass did not check once its newest epoch is older than *retention_secs*."""
    checked = {target.unit for target in targets}
    for unit, state in list(units.items()):
        newest = _newest_epoch(state)
        if unit not in checked and (newest is None or now - newest > retention_secs):
            del units[unit]


def _say_unarmed(spec: TierSpec, host: Host, results: Sequence[_UnitResult]) -> None:
    unwritten = f"its state file ({spec.state_file.relpath}) could not be written"
    for result in results:
        unit = result.decision.unit
        if result.revive_attempted:
            host.log(
                f"{spec.name}: {unit} revive cap is unarmed: {unwritten}, so the next "
                "failing checks can revive it again at once"
            )
        if result.page_attempted:
            host.log(
                f"{spec.name}: {unit} page spacing is unarmed: {unwritten}, so "
                "the next tick can page again at once"
            )


class LivenessCoverage(StrEnum):
    PROBED = "probed"
    DISABLED = "disabled"
    START_LIMIT_HIT = "start-limit-hit"
    IN_GRACE = "in-grace"
    LEASED = "leased"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class UnitCoverage:
    unit: str
    coverage: LivenessCoverage


def liveness_coverage(spec: TierSpec, host: Host) -> tuple[UnitCoverage, ...]:
    """Whether this tick's liveness pass would probe each unit, answered without probing, sampling or writing.

    The gates are the pass's, in its order: start-limit-hit (when the policy
    has a crash-loop step), enabled, startup grace, the held lease's current
    units. A unit whose reads raise is unknown, with one WARNING. An
    enumeration that raises or finds nothing covers no unit, with one WARNING.
    """
    policy = spec.liveness
    if policy is None:
        return ()
    lease = _LeaseOnce(spec, host)
    targets = _guarded(host, f"the {spec.name} units", lambda: _targets(spec, host))
    if targets is None:
        return ()
    _warn_if_none_installed(spec, host, targets)
    return tuple(_unit_coverage(spec, policy, host, target.unit, lease) for target in targets)


def _unit_coverage(
    spec: TierSpec, policy: LivenessPolicy, host: Host, unit: str, lease: _LeaseOnce
) -> UnitCoverage:
    try:
        coverage = _coverage_gate(spec, policy, host, unit, lease)
    except Exception as exc:
        host.warning(
            f"{spec.name}: could not read {unit}'s liveness coverage "
            f"({_exception_text(exc)}); showing {LivenessCoverage.UNKNOWN}"
        )
        coverage = LivenessCoverage.UNKNOWN
    return UnitCoverage(unit, coverage)


def _coverage_gate(
    spec: TierSpec, policy: LivenessPolicy, host: Host, unit: str, lease: _LeaseOnce
) -> LivenessCoverage:
    if policy.crash_loop is not None and _start_limit_hit(host, unit):
        return LivenessCoverage.START_LIMIT_HIT
    if not host.systemd.is_enabled(unit):
        return LivenessCoverage.DISABLED
    if _elapsed_in_startup_grace(host.systemd.show(unit, _START_MONOTONIC), spec, host) is not None:
        return LivenessCoverage.IN_GRACE
    if _restarting_lease(lease.reading(), unit) is not None:
        return LivenessCoverage.LEASED
    return LivenessCoverage.PROBED


def _start_limit_hit(host: Host, unit: str) -> bool:
    return restart_status(host.systemd.show(unit, *RESTART_STATUS_PROPS)).start_limit_hit


def _keep(units: dict[str, UnitState], unit: str, state: UnitState) -> None:
    if state == UnitState():
        units.pop(unit, None)
    else:
        units[unit] = state


def _persisted(spec: TierSpec, host: Host, before: TierState, after: TierState) -> bool:
    """Whether the state file holds *after*: an unchanged state needs no write, and a raising write failed."""
    if after == before:
        return True
    try:
        return host.write_state(spec, after)
    except Exception as exc:
        host.warning(
            f"{spec.name}: writing its state file ({spec.state_file.relpath}) raised "
            f"{_exception_text(exc)}"
        )
        return False


def _age(epoch: float, now: float) -> str:
    return f"{now - epoch:.0f}s"


@dataclass(frozen=True)
class _StalenessResult:
    decision: TierDecision
    state: TierState
    page_attempted: bool


def _describe_removed(paths: tuple[str, ...], shown: int = 5) -> str:
    rest = len(paths) - shown
    return ", ".join(paths[:shown]) + (f" (+{rest} more)" if rest > 0 else "")


@dataclass(frozen=True)
class _UnitReading:
    """One walked unit's start properties.

    *show* is None when the unit is disabled or systemd printed nothing for it:
    such a unit anchors no removal probe and is never stale.
    """

    unit: str
    show: UnitShow | None


class _StalenessCheck:
    """One tier's staleness evaluation: the gate it reaches, the state it leaves behind, and whether it paged."""

    def __init__(
        self, spec: TierSpec, policy: StalenessPolicy, host: Host, prior: TierState, now: float
    ) -> None:
        self.spec, self.policy, self.host = spec, policy, host
        self.state, self.now = prior, now
        self.gate = Gate.LEASE_OVERRUN
        self.page_attempted = False
        self.waiver: ModuleRemovals | None = None
        self._readings: tuple[_UnitReading, ...] | None = None
        self._unreadable: set[str] = set()

    def decision(
        self, kind: StalenessOutcome, detail: str, stale_units: tuple[str, ...] = ()
    ) -> TierDecision:
        return TierDecision(self.spec.name, kind, stale_units, self.waiver is not None, detail)

    def run(self) -> _StalenessResult:
        try:
            decision = self._gates()
        except Exception as exc:
            decision = self.decision(
                StalenessOutcome.ERROR, f"at gate {self.gate}: {_exception_text(exc)}"
            )
        return _StalenessResult(decision, self.state, self.page_attempted)

    def _lease(self) -> LeaseReading | None:
        tier = self.spec.lease_tier
        return None if tier is None else self.host.lease_reading(tier)

    def _gates(self) -> TierDecision:
        reading = self._lease()
        if reading is not None and reading.state is LeaseState.OVERRUN:
            self._page_overrun(reading)
        self.gate = Gate.MIN_INTERVAL
        clock_decision = self._deploy_clock_gates(self.host.read_clock(self.policy.clock))
        if clock_decision is not None:
            self.gate = Gate.REMOVAL_WAIVER
            self.waiver = self._due_removals(self._unit_readings(), self.now)
            if self.waiver is None:
                return clock_decision
        self.gate = Gate.LEASE
        if reading is not None and reading.held:
            return self.decision(
                StalenessOutcome.LEASED,
                f"a restart is in flight ({self._holder(reading)}); not redeploying",
            )
        self.gate = Gate.COMMIT
        commit = self.host.newest_commit_epoch(self.policy.watched_paths)
        if commit is None:
            return self.decision(
                StalenessOutcome.NO_COMMIT, "no commit touches the watched paths"
            )
        if self.waiver is None and self.now - commit < self.policy.head_start_secs:
            return self.decision(
                StalenessOutcome.HEAD_START,
                f"newest watched commit {commit} is {_age(commit, self.now)} old, inside the "
                f"{self.policy.head_start_secs}s commit grace",
            )
        self.gate = Gate.UNITS
        stale = self._stale_units(commit)
        if not stale:
            return self.decision(
                StalenessOutcome.FRESH, f"no enabled unit started before commit {commit}"
            )
        self.gate = Gate.RECHECK
        names = tuple(unit for unit, _start in stale)
        held = self._recheck(names)
        if held is not None:
            return held
        self.gate = Gate.DELEGATE
        return self._delegate(stale, commit)

    def _holder(self, reading: LeaseReading) -> str:
        return f"lease {reading.state.value}: {describe(reading.lease, now=self.now)}"

    def _deploy_clock_gates(self, last_deploy: float | None) -> TierDecision | None:
        policy = self.policy
        hold = _clock_hold(policy.min_interval_secs, last_deploy, self.now)
        if hold is not None:
            return self.decision(
                StalenessOutcome.MIN_INTERVAL,
                f"deploy clock {hold.age_secs:.0f}s old, inside the "
                f"{policy.min_interval_secs}s min interval; {hold.remaining_secs:.0f}s remain",
            )
        self.gate = Gate.HEAD_START
        hold = _clock_hold(policy.min_interval_secs + policy.head_start_secs, last_deploy, self.now)
        if hold is not None:
            return self.decision(
                StalenessOutcome.HEAD_START,
                f"deploy clock {hold.age_secs:.0f}s old, inside the "
                f"{policy.min_interval_secs}s min interval plus the {policy.head_start_secs}s "
                f"head start; {hold.remaining_secs:.0f}s remain",
            )
        return None

    def _due_removals(
        self, readings: tuple[_UnitReading, ...], now: float
    ) -> ModuleRemovals | None:
        """The removals that waive the clock gates: probed from the oldest enabled unit's start, due once their grace passed."""
        waiver = self.policy.removal_waiver
        if waiver is None:
            return None
        anchor = self._oldest_enabled_start(readings)
        if anchor is None:
            return None
        probe = self.host.removed_modules_since(anchor, waiver.watched_paths)
        self._journal_probe_warnings(probe.warnings)
        removals = probe.removals
        if removals is None or now - removals.first_landed < waiver.grace_secs:
            return None
        return removals

    def _oldest_enabled_start(self, readings: tuple[_UnitReading, ...]) -> int | None:
        prop = self.policy.start_property.value
        starts = (reading.show.epoch(prop) for reading in readings if reading.show is not None)
        return min((start for start in starts if start is not None), default=None)

    def _journal_probe_warnings(self, warnings: tuple[str, ...]) -> None:
        if not warnings:
            return
        due, quiet_logged = _journal_due(
            _QuietLine.REMOVAL_PROBE_WARNING, _BUCKETED, self.state.quiet_logged, self.now
        )
        if not due:
            return
        self.state = replace(self.state, quiet_logged=quiet_logged)
        for warning in warnings:
            self.host.warning(f"{self.spec.name}: {warning}")

    def _unit_readings(self) -> tuple[_UnitReading, ...]:
        if self._readings is None:
            self._readings = self._read_units()
        return self._readings

    def _read_units(self) -> tuple[_UnitReading, ...]:
        readings = (self._read_unit(unit) for unit in _staleness_units(self.spec, self.host))
        return tuple(reading for reading in readings if reading is not None)

    def _read_unit(self, unit: str) -> _UnitReading | None:
        """The unit's reading; None, with one line naming the gate, when a read raises."""
        gate = Gate.ENABLED
        try:
            if not self.host.systemd.is_enabled(unit):
                return _UnitReading(unit, None)
            gate = Gate.STARTUP_GRACE
            show = self.host.systemd.show(unit, _START_MONOTONIC, self.policy.start_property.value)
        except Exception as exc:
            if unit not in self._unreadable:
                self._unreadable.add(unit)
                self.host.warning(
                    render_unit_decision(
                        UnitDecision(
                            self.spec.name, unit, UnitOutcome.ERROR, gate,
                            f"{_exception_text(exc)}; left out of this staleness pass",
                        )
                    )
                )
            return None
        return _UnitReading(unit, show)

    def _stale_units(self, commit: int) -> tuple[tuple[str, int], ...]:
        prop = self.policy.start_property.value
        stale: list[tuple[str, int]] = []
        for reading in self._unit_readings():
            show = reading.show
            if show is None or _elapsed_in_startup_grace(show, self.spec, self.host) is not None:
                continue
            start = show.epoch(prop)
            if start is not None and start < commit:
                stale.append((reading.unit, start))
        return tuple(stale)

    def _recheck(self, stale_units: tuple[str, ...]) -> TierDecision | None:
        now = self.host.now()
        hold = _clock_hold(self.policy.min_interval_secs, self.host.read_clock(self.policy.clock), now)
        if hold is not None and not self._waiver_still_due(now):
            clock = (
                f"{hold.age_secs:.0f}s old, inside the {self.policy.min_interval_secs}s min interval"
            )
            if self.waiver is not None:
                held = f"the deploy clock is {clock}, and a fresh probe no longer finds the removal due"
            else:
                held = f"the deploy clock was stamped while this pass probed units: {clock}"
            return self.decision(StalenessOutcome.RECHECK_HELD, held, stale_units)
        reading = self._lease()
        if reading is not None and reading.held:
            return self.decision(
                StalenessOutcome.RECHECK_HELD,
                f"a restart took the lease while this pass probed units ({self._holder(reading)})",
                stale_units,
            )
        return None

    def _waiver_still_due(self, now: float) -> bool:
        return self.waiver is not None and self._due_removals(self._read_units(), now) is not None

    def _delegate(self, stale: tuple[tuple[str, int], ...], commit: int) -> TierDecision:
        redeploy = self.policy.redeploy
        prop = self.policy.start_property.value
        evidence = "; ".join(
            f"{unit} {prop} {start} precedes the newest watched commit {commit}"
            for unit, start in stale
        )
        if self.waiver is not None:
            evidence += (
                "; the module-removal waiver crossed the clock gates, removed since the oldest "
                f"running unit started: {_describe_removed(self.waiver.paths)}"
            )
        names = tuple(unit for unit, _start in stale)
        outcome = self.host.systemd.register_transient(
            redeploy.transient_unit, redeploy.argv, setenv=redeploy.setenv
        )
        if outcome.registration is Registration.FAILED:
            return self.decision(
                StalenessOutcome.DELEGATE_FAILED,
                f"{evidence}; registering {redeploy.transient_unit} failed: {outcome.detail}",
                names,
            )
        if outcome.registration is Registration.ALREADY_RUNNING:
            registered = f"{redeploy.transient_unit} is already in flight; this tick's registration is a no-op"
        else:
            banner = f": {outcome.detail}" if outcome.detail else ""
            registered = f"registered {redeploy.transient_unit}{banner}"
        return self.decision(StalenessOutcome.DELEGATED, f"{evidence}; {registered}", names)

    def _page_overrun(self, reading: LeaseReading) -> None:
        sentinel = f"{self.spec.name}-lease-overrun"
        last = self.state.last_page.get(sentinel)
        if last is not None and self.now - last < LEASE_OVERRUN_PAGE_INTERVAL_SECS:
            return
        self.state = replace(self.state, last_page={**self.state.last_page, sentinel: self.now})
        self.page_attempted = True
        holder = describe(reading.lease, now=self.now)
        filed = self.host.file_page(
            Page(
                sentinel=sentinel,
                severity=PAGE_SEVERITY,
                category=PAGE_CATEGORY,
                agent_role=LEASE_OVERRUN_AGENT_ROLE,
                summary=f"the {self.spec.name} restart sweep has held its lease past the tier's max age",
                detail=(
                    f"The {self.spec.name} sweep lock is still held and its lease is past the "
                    f"tier's max age ({holder}). Every reader keeps treating the tier as in "
                    f"flight, so no {self.spec.name} staleness redeploy runs until the holder "
                    "exits. OPERATIONS.md section 8, 'Fleet redeploy & watchdog', says how to "
                    "read the lease."
                ),
            )
        )
        verdict = "filed" if filed else "NOT filed"
        self.host.log(
            f"{self.spec.name}: lease overrun page {sentinel} {verdict} "
            f"(lease {reading.state.value}: {holder}); next attempt in at most "
            f"{LEASE_OVERRUN_PAGE_INTERVAL_SECS}s"
        )


def staleness_pass(spec: TierSpec, host: Host) -> TierDecision:
    """Redeploy the tier once when an enabled unit started before the newest watched commit.

    Gate order: lease overrun page (the pass continues), min interval on the
    tier clock, head start, the removal waiver (probed only while a clock gate
    holds; a due removal crosses both clock gates and the commit grace, never
    the lease), held lease, newest commit and its grace, per-unit enabled /
    startup grace / start property, then a re-check of the min interval (crossed
    only while a fresh probe still finds the removal due) and the lease
    immediately before the one registration. The units
    are the static ones, or the installed sockets' services that are running;
    a unit whose reads raise is journaled once and left out. A state read that
    raises is an error at gate state and acts on nothing.
    """
    policy = spec.staleness
    if policy is None:
        return TierDecision(spec.name, StalenessOutcome.FRESH, (), False, "no staleness policy")
    refused = unsupported(spec)
    if refused:
        refusal = TierDecision(
            spec.name, StalenessOutcome.ERROR, (), False, _refusal_detail(refused)
        )
        host.log(render_tier_decision(refusal))
        return refusal
    try:
        state = host.read_state(spec)
        now = host.now()
    except Exception as exc:
        failed = TierDecision(
            spec.name, StalenessOutcome.ERROR, (), False,
            f"at gate {Gate.STATE}: {_exception_text(exc)}; acting on nothing",
        )
        host.log(render_tier_decision(failed))
        return failed
    result = _StalenessCheck(spec, policy, host, state, now).run()
    due, quiet_logged = _journal_due(
        result.decision.kind, QUIET_STALENESS, result.state.quiet_logged, now
    )
    if due:
        host.log(render_tier_decision(result.decision))
    persisted = _persisted(spec, host, state, replace(result.state, quiet_logged=quiet_logged))
    if result.page_attempted and not persisted:
        host.log(
            f"{spec.name}: lease overrun page spacing is unarmed: its state file "
            f"({spec.state_file.relpath}) could not be written, so the next tick can page "
            "again at once"
        )
    return result.decision


_T = TypeVar("_T")
_UNKNOWN = "unknown"


def _guarded(host: Host, label: str, read: Callable[[], _T]) -> _T | None:
    try:
        return read()
    except Exception as exc:
        host.warning(f"report: could not read {label} ({_exception_text(exc)}); showing unknown")
        return None


def render_age_hours(epoch: float | None, now: float) -> str:
    return _UNKNOWN if epoch is None else f"{(now - epoch) / 3600:.1f}h"


def _probe_label(probe: Probe, target: UnitTarget) -> str:
    if isinstance(probe, PortAndHttp):
        return f"port {probe.port} + {urlsplit(probe.url).path}"
    if isinstance(probe, PortAndActiveState):
        return f"port {target.port} + ActiveState"
    return f"HTTP 200 from {probe.url}"


def _streak_label(state: TierState | None, unit: str, streak: Streak) -> str:
    if state is None:
        return _UNKNOWN
    count = state.units.get(unit, UnitState()).streak
    return f"{count}/{streak.threshold}" if count > 0 else "none"


def _revive_age(state: TierState | None, unit: str, now: float) -> str:
    if state is None:
        return _UNKNOWN
    return render_age_hours(state.units.get(unit, UnitState()).last_revive, now)


def heartbeat_age_label(host: Host, unit: str) -> str:
    """The unit's heartbeat age as the wedge signal reads it: '<n>s', 'absent' without a stamp, 'unknown' when a read raises.

    Read-only: one systemctl show and one heartbeat read through *host*.
    """

    def label() -> str:
        show = host.systemd.show(unit, _START_MONOTONIC)
        age = _heartbeat_age(host, unit, show, host.now())
        return "absent" if age is None else f"{age:.0f}s"

    return _guarded(host, f"{unit}'s heartbeat", label) or _UNKNOWN


class RawStaleness(StrEnum):
    STALE = "stale"
    FRESH = "fresh"
    UNKNOWN = "unknown"
    NOT_RUNNING = "not-running"


@dataclass(frozen=True)
class UnitStaleness:
    unit: str
    start_epoch: int | None
    verdict: RawStaleness
    supervised: bool


@dataclass(frozen=True)
class StalenessView:
    """Each covered unit's start against the newest watched commit, with no gate applied."""

    newest_commit: int | None
    last_deploy: float | None
    units: tuple[UnitStaleness, ...]

    @property
    def any_stale(self) -> bool:
        return any(row.verdict is RawStaleness.STALE for row in self.units)


@dataclass(frozen=True)
class _ViewRow:
    """A unit the view lists; a static unit counts as running, as its report always has."""

    unit: str
    running: bool
    supervised: bool


def staleness_view(spec: TierSpec, host: Host) -> StalenessView | None:
    """The tier's raw staleness, read-only; a read that raises degrades its own field with one WARNING.

    The rows are the static units, or the running units of the socket glob's
    services (supervised when a socket is installed) then the installed units
    that are not running. None when the spec has no staleness policy.
    """
    policy = spec.staleness
    if policy is None:
        return None
    last_deploy = _guarded(
        host, f"the {spec.name} deploy clock", lambda: host.read_clock(policy.clock)
    )
    commit = _guarded(
        host,
        f"the {spec.name} newest watched commit",
        lambda: host.newest_commit_epoch(policy.watched_paths),
    )
    rows = _guarded(host, f"the {spec.name} units", lambda: _view_rows(spec, host)) or ()
    return StalenessView(
        commit, last_deploy, tuple(_unit_staleness(host, policy, row, commit) for row in rows)
    )


def _view_rows(spec: TierSpec, host: Host) -> tuple[_ViewRow, ...]:
    if isinstance(spec.units, StaticUnits):
        return tuple(_ViewRow(unit, True, True) for unit in spec.units.units)
    installed = tuple(target.unit for target in _targets(spec, host))
    running = host.systemd.running_units(spec.units.service_glob)
    return (
        *(_ViewRow(unit, True, unit in installed) for unit in running),
        *(_ViewRow(unit, False, True) for unit in installed if unit not in running),
    )


def _unit_staleness(
    host: Host, policy: StalenessPolicy, row: _ViewRow, commit: int | None
) -> UnitStaleness:
    prop = policy.start_property.value

    def start_epoch() -> int | None:
        show = host.systemd.show(row.unit, prop)
        return None if show is None else show.epoch(prop)

    start = _guarded(host, f"{row.unit}'s {prop}", start_epoch)
    return UnitStaleness(row.unit, start, _raw_verdict(row.running, start, commit), row.supervised)


def _raw_verdict(running: bool, start: int | None, commit: int | None) -> RawStaleness:
    if not running:
        return RawStaleness.NOT_RUNNING
    if start is None or commit is None:
        return RawStaleness.UNKNOWN
    return RawStaleness.STALE if start < commit else RawStaleness.FRESH


def _report_tier(spec: TierSpec, policy: LivenessPolicy, host: Host, out: TextIO) -> bool:
    now = host.now()
    state = _guarded(host, f"the {spec.name} state", lambda: host.read_state(spec))
    view = staleness_view(spec, host)
    verdicts = {} if view is None else {row.unit: row.verdict.value for row in view.units}
    deploy = None if view is None else view.last_deploy
    for target in _guarded(host, f"the {spec.name} units", lambda: _targets(spec, host)) or ():
        unit = target.unit
        reading = _guarded(
            host, f"{unit}'s probe", partial(read_probe, policy.probe, target, host)
        )
        print(
            f"{spec.name}: {unit} liveness ({_probe_label(policy.probe, target)}): "
            f"{_UNKNOWN if reading is None else reading.verdict.value} "
            f"| streak: {_streak_label(state, unit, policy.streak)} "
            f"| LIVENESS-RESTART-AGE: {_revive_age(state, unit, now)} "
            f"| DEPLOY-AGE: {render_age_hours(deploy, now)} | staleness: {verdicts.get(unit, _UNKNOWN)}",
            file=out,
        )
    return view is not None and view.any_stale


def report(specs: Sequence[TierSpec], host: Host, out: TextIO) -> int:
    """Print one line per supervised unit; 1 when any unit's raw staleness verdict is stale, else 0.

    Read-only: only Host's read methods are called. The staleness verdict is
    staleness_view's, with no gate applied.
    """
    stale = [
        _report_tier(spec, spec.liveness, host, out) for spec in specs if spec.liveness is not None
    ]
    return 1 if any(stale) else 0
