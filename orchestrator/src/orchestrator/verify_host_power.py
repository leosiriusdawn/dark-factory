"""A verify host's battery, and whether it may take new verifies (task 9050).

Only ``BAT*`` nodes are read, never an AC adapter's ``online``: an undersized
USB-C supply reports online while the battery drains. "Discharging" means any
battery is discharging and the level is the highest capacity, the same rules
as the laptop's own hard-floor guard, ``scripts/laptop_battery_guard.py::decide``.
"""
from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum
from typing import Protocol

from orchestrator.verify_host_battery_config import (
    VerifyHostBatteryConfig,
    check_battery_thresholds,
)
from orchestrator.verify_runner import RunnerUnavailable

logger = logging.getLogger(__name__)

POWER_SUPPLY_DIR = '/sys/class/power_supply'

_POWER_SUPPLY_SCRIPT = r"""[ -d "$1" ] || exit 2
for battery in "$1"/BAT*; do
  [ -e "$battery" ] || continue
  capacity=$(cat "$battery/capacity") || exit 3
  status=$(cat "$battery/status") || exit 3
  printf '%s\t%s\t%s\n' "${battery##*/}" "$capacity" "$status"
done
"""


def power_supply_argv(power_supply_dir: str = POWER_SUPPLY_DIR) -> list[str]:
    return ['sh', '-c', _POWER_SUPPLY_SCRIPT, 'sh', power_supply_dir]


class BatteryStatus(StrEnum):
    CHARGING = 'Charging'
    DISCHARGING = 'Discharging'
    NOT_CHARGING = 'Not charging'
    FULL = 'Full'
    UNKNOWN = 'Unknown'


@dataclass(frozen=True)
class BatteryReading:
    name: str
    status: BatteryStatus
    capacity: int

    def __post_init__(self) -> None:
        if not 0 <= self.capacity <= 100:
            raise ValueError(f'{self.name}: capacity {self.capacity} is outside 0..100')


@dataclass(frozen=True)
class HostPower:
    batteries: tuple[BatteryReading, ...]

    @property
    def discharging(self) -> bool:
        return any(b.status is BatteryStatus.DISCHARGING for b in self.batteries)

    @property
    def charging_or_full(self) -> bool:
        return not self.discharging and all(
            b.status in (BatteryStatus.CHARGING, BatteryStatus.FULL) for b in self.batteries
        )

    @property
    def level(self) -> int | None:
        return max((b.capacity for b in self.batteries), default=None)

    def describe(self) -> str:
        if not self.batteries:
            return 'no battery'
        return ', '.join(f'{b.name} {b.status} {b.capacity}%' for b in self.batteries)


class PowerReadError(Exception):
    """A host was reached but its battery could not be read."""


def _parse_line(line: str) -> BatteryReading:
    fields = line.split('\t')
    if len(fields) != 3:
        raise PowerReadError(f'power_supply line {line!r}: expected name, capacity and status')
    name, capacity, status = fields
    try:
        return BatteryReading(name, BatteryStatus(status), int(capacity))
    except ValueError as exc:
        raise PowerReadError(f'power_supply line {line!r}: {exc}') from exc


def parse_power_supply(stdout: str) -> HostPower:
    return HostPower(batteries=tuple(_parse_line(line) for line in stdout.splitlines() if line))


@dataclass(frozen=True)
class BatteryPolicy:
    floor_percent: int
    readmit_percent: int

    def __post_init__(self) -> None:
        check_battery_thresholds(self.floor_percent, self.readmit_percent)

    @classmethod
    def of(cls, config: VerifyHostBatteryConfig) -> BatteryPolicy:
        return cls(floor_percent=config.floor_percent, readmit_percent=config.readmit_percent)

    def refuses(self, power: HostPower) -> bool:
        level = power.level
        return power.discharging and level is not None and level < self.floor_percent

    def readmits(self, power: HostPower) -> bool:
        level = power.level
        if level is None or level >= self.readmit_percent:
            return True
        return power.charging_or_full and level >= self.floor_percent


class PowerProbeRunner(Protocol):
    async def env_probe_run(self) -> Callable[..., Awaitable[tuple[int, str, str]]]: ...


async def read_host_power(runner: PowerProbeRunner) -> HostPower:
    """RunnerUnavailable means not reached; any other read failure is a PowerReadError."""
    try:
        return await _read_power_supply(runner)
    except (RunnerUnavailable, PowerReadError):
        raise
    except Exception as exc:
        raise PowerReadError(f'power_supply read failed: {type(exc).__name__}: {exc}') from exc


async def _read_power_supply(runner: PowerProbeRunner) -> HostPower:
    run = await runner.env_probe_run()
    rc, stdout, stderr = await run(power_supply_argv())
    if rc != 0:
        raise PowerReadError(f'power_supply read exited {rc}: {stderr.strip()}')
    return parse_power_supply(stdout)


class HostPowerGate:
    """Whether a remote verify host's battery admits new work.

    An unreached host re-raises RunnerUnavailable. A reached host whose battery
    cannot be read fails open: it is admitted, because the laptop's own guard
    owns the hard floor. The first unreadable read of an episode logs a WARNING
    and every repeat logs at DEBUG, until a good read re-arms the host.
    """

    def __init__(self, policy: BatteryPolicy) -> None:
        self._policy = policy
        self._warned: set[str] = set()

    async def admission_refusal(self, host: str, runner: PowerProbeRunner) -> str | None:
        power = await self._read(host, runner)
        if power is None or not self._policy.refuses(power):
            return None
        return self._reason(power, 'discharging below the floor')

    async def readmission_refusal(self, host: str, runner: PowerProbeRunner) -> str | None:
        power = await self._read(host, runner)
        if power is None or self._policy.readmits(power):
            return None
        return self._reason(power, 'not yet recharged')

    def _reason(self, power: HostPower, verdict: str) -> str:
        return (
            f'battery {power.describe()}: {verdict} (floor {self._policy.floor_percent}%, '
            f'readmit at {self._policy.readmit_percent}%)'
        )

    async def _read(self, host: str, runner: PowerProbeRunner) -> HostPower | None:
        try:
            power = await read_host_power(runner)
        except PowerReadError as exc:
            self._log_unreadable(host, exc)
            return None
        self._warned.discard(host)
        return power

    def _log_unreadable(self, host: str, exc: PowerReadError) -> None:
        if host in self._warned:
            logger.debug('verify host %s: battery still unreadable, admitting it (%s)', host, exc)
            return
        self._warned.add(host)
        logger.warning(
            'verify host %s: battery unreadable, admitting it regardless (%s)',
            host, exc, exc_info=exc.__cause__ is not None,
        )
