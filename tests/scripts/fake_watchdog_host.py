"""An in-memory Host for scripts/_supervision.py's passes: virtual clocks, scripted answers, recorded calls.

FakeSystemd answers with the real scripts/_systemd.py value types, so a revive
line carries the real ReviveOutcome wording. Every call either double receives
is appended to ``FakeHost.calls`` as ``(name, args)``; ``mutating_calls``
counts the ones that change the world.

An answer given as ``Answers(a, b, ...)`` is handed out one value per call, the
last repeating; a callable answer is called each time. That is how a test
changes a clock or lease between a pass's first read and its re-check.
"""
from __future__ import annotations

import fnmatch
import urllib.error
from collections.abc import Callable, Mapping, Sequence
from types import MappingProxyType

from _supervision import Page, RemovalProbe, TierSpec, TierState
from _systemd import (
    Registration,
    ReviveOutcome,
    SocketUnit,
    TransientOutcome,
    UnitShow,
)
from shared.fleet_coordination import FleetFile, Lease, LeaseReading, LeaseState, Tier

MUTATING_CALLS = frozenset({"revive", "register_transient", "write_state", "file_page"})

NO_LEASE = LeaseReading(LeaseState.NONE, None, False)


class Answers:
    """Successive answers to one question; the last one repeats once the rest are used."""

    def __init__(self, *values: object) -> None:
        if not values:
            raise ValueError("Answers needs at least one value")
        self._values = list(values)

    def next(self) -> object:
        return self._values.pop(0) if len(self._values) > 1 else self._values[0]


def _answer(value: object) -> object:
    if isinstance(value, Answers):
        return value.next()
    if callable(value):
        return value()
    return value


def offline_urlopen(*_args: object, **_kwargs: object) -> None:
    """A urllib.request.urlopen stand-in for code that fetches outside any Host, such as --report's recon-busy line."""
    raise urllib.error.URLError("fused-memory is not reachable from tests")


def held_lease(
    *units: str,
    tier: Tier = Tier.FUSED_MEMORY,
    state: LeaseState = LeaseState.LIVE,
    started_ts: float = 0.0,
    pid: int = 4242,
) -> LeaseReading:
    return LeaseReading(state, Lease(tier, pid, started_ts, tuple(units)), True)


Record = Callable[[str, tuple[object, ...]], None]


class FakeSystemd:
    """C4's SystemdPort over per-unit property tables."""

    def __init__(self, record: Record) -> None:
        self._record = record
        self.props: dict[str, dict[str, str]] = {}
        self.enabled: set[str] = set()
        self.running: list[str] = []
        self.sockets: list[SocketUnit] = []
        self.in_flight: set[str] = set()
        self.failing_units: dict[str, Exception] = {}
        self.revive_result: Callable[[str], ReviveOutcome] | Exception = (
            lambda unit: ReviveOutcome(unit=unit, timed_out=(), failed=())
        )
        self.registration = Registration.REGISTERED
        self.registration_detail = "Running as unit: fm-staleness-redeploy.service"
        self.revives: list[tuple[str, bool, bool]] = []
        self.registrations: list[tuple[str, tuple[str, ...], dict[str, str]]] = []

    def _touch(self, name: str, unit: str, *args: object) -> None:
        self._record(name, (unit, *args))
        if unit in self.failing_units:
            raise self.failing_units[unit]

    def show(self, unit: str, *props: str) -> UnitShow | None:
        self._touch("show", unit, *props)
        if unit not in self.props:
            return None
        table = self.props[unit]
        return UnitShow(
            unit=unit,
            props=MappingProxyType({prop: (table[prop],) for prop in props if prop in table}),
        )

    def running_units(self, glob: str) -> tuple[str, ...]:
        self._record("running_units", (glob,))
        return tuple(unit for unit in self.running if fnmatch.fnmatchcase(unit, glob))

    def installed_sockets(self, glob: str) -> tuple[SocketUnit, ...]:
        self._record("installed_sockets", (glob,))
        return tuple(self.sockets)

    def is_enabled(self, unit: str) -> bool:
        self._touch("is_enabled", unit)
        return unit in self.enabled

    def is_in_flight(self, unit: str) -> bool:
        self._touch("is_in_flight", unit)
        return unit in self.in_flight

    def revive(self, unit: str, *, no_block: bool, reset_socket: bool) -> ReviveOutcome:
        self._touch("revive", unit, no_block, reset_socket)
        self.revives.append((unit, no_block, reset_socket))
        if isinstance(self.revive_result, Exception):
            raise self.revive_result
        return self.revive_result(unit)

    def register_transient(
        self, unit: str, argv: Sequence[str], *, setenv: Mapping[str, str] = MappingProxyType({})
    ) -> TransientOutcome:
        self._touch("register_transient", unit, tuple(argv), dict(setenv))
        self.registrations.append((unit, tuple(argv), dict(setenv)))
        return TransientOutcome(unit, self.registration, self.registration_detail)


class FakeHost:
    """C4's Host with virtual wall and monotonic clocks that advance together."""

    def __init__(self, *, now: float = 2_000_000_000.0, monotonic: float = 500_000.0) -> None:
        self.calls: list[tuple[str, tuple[object, ...]]] = []
        self.systemd = FakeSystemd(self._record)
        self.wall = now
        self.mono = monotonic
        self.listening: dict[int, object] = {}
        self.statuses: dict[str, object] = {}
        self.heartbeats: dict[str, object] = {}
        self.commit_epoch: object = None
        self.removals: object = RemovalProbe(None)
        self.clocks: dict[FleetFile, object] = {}
        self.leases: dict[Tier, object] = {}
        self.states: dict[str, TierState] = {}
        self.write_fails = False
        self.page_fails = False
        self.raising: dict[str, Exception] = {}
        self.pages: list[Page] = []
        self.lines: list[str] = []

    def _record(self, name: str, args: tuple[object, ...]) -> None:
        self.calls.append((name, args))
        if name in self.raising:
            raise self.raising[name]

    def advance(self, secs: float) -> None:
        self.wall += secs
        self.mono += secs

    def start_unit(self, unit: str, *, ago_secs: float, enabled: bool = True) -> None:
        """Record *unit* as an instance that started *ago_secs* before now on both clocks."""
        started_wall = int(self.wall - ago_secs)
        self.systemd.props[unit] = {
            "ExecMainStartTimestampMonotonic": str(int((self.mono - ago_secs) * 1_000_000)),
            "ExecMainStartTimestamp": f"@{started_wall}",
            "ActiveEnterTimestamp": f"@{started_wall}",
        }
        if enabled:
            self.systemd.enabled.add(unit)
        else:
            self.systemd.enabled.discard(unit)
        if unit not in self.systemd.running:
            self.systemd.running.append(unit)

    def install_socket(
        self, service: str, port: int, *, enabled: bool = True, ago_secs: float = 3600
    ) -> None:
        """Install *service*'s activation socket on *port* and start the service *ago_secs* ago."""
        socket = service.removesuffix(".service") + ".socket"
        self.systemd.sockets.append(SocketUnit(socket, service, port))
        self.start_unit(service, ago_secs=ago_secs, enabled=enabled)

    def called(self, name: str) -> list[tuple[object, ...]]:
        return [args for called, args in self.calls if called == name]

    @property
    def mutating_calls(self) -> int:
        return sum(1 for name, _args in self.calls if name in MUTATING_CALLS)

    def port_listening(self, port: int) -> bool | None:
        self._record("port_listening", (port,))
        answer = _answer(self.listening.get(port, True))
        assert answer is None or isinstance(answer, bool)
        return answer

    def http_status(self, url: str, timeout_secs: float) -> int | None:
        self._record("http_status", (url, timeout_secs))
        answer = _answer(self.statuses.get(url, 200))
        assert answer is None or isinstance(answer, int)
        return answer

    def heartbeat_epoch(self, unit: str) -> float | None:
        """A unit absent from ``heartbeats`` answers a stamp written just now; None scripts a missing heartbeat file."""
        self._record("heartbeat_epoch", (unit,))
        answer = _answer(self.heartbeats.get(unit, self.wall))
        assert answer is None or isinstance(answer, int | float)
        return answer

    def newest_commit_epoch(self, paths: Sequence[str]) -> int | None:
        self._record("newest_commit_epoch", (tuple(paths),))
        answer = _answer(self.commit_epoch)
        assert answer is None or isinstance(answer, int)
        return answer

    def removed_modules_since(self, epoch: float, paths: Sequence[str]) -> RemovalProbe:
        self._record("removed_modules_since", (epoch, tuple(paths)))
        answer = _answer(self.removals)
        assert isinstance(answer, RemovalProbe)
        return answer

    def now(self) -> float:
        return self.wall

    def monotonic(self) -> float:
        return self.mono

    def read_clock(self, file: FleetFile) -> float | None:
        self._record("read_clock", (file,))
        answer = _answer(self.clocks.get(file))
        assert answer is None or isinstance(answer, int | float)
        return answer

    def read_state(self, spec: TierSpec) -> TierState:
        self._record("read_state", (spec.name,))
        return self.states.get(spec.name, TierState.empty())

    def write_state(self, spec: TierSpec, state: TierState) -> bool:
        self._record("write_state", (spec.name, state))
        if self.write_fails:
            return False
        self.states[spec.name] = state
        return True

    def lease_reading(self, tier: Tier) -> LeaseReading:
        self._record("lease_reading", (tier,))
        answer = _answer(self.leases.get(tier, NO_LEASE))
        assert isinstance(answer, LeaseReading)
        return answer

    def file_page(self, page: Page) -> bool:
        self._record("file_page", (page,))
        self.pages.append(page)
        return not self.page_fails

    def log(self, line: str) -> None:
        self.lines.append(line)

    def warning(self, line: str) -> None:
        self.lines.append(f"WARNING: {line}")
