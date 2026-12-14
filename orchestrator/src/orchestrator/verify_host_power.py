"""A verify host's battery, and whether it may take new verifies (task 9050).

Only ``BAT*`` nodes are read, never an AC adapter's ``online``: an undersized
USB-C supply reports online while the battery drains. "Discharging" means any
battery is discharging and the level is the highest capacity, the same rules
as the laptop's own hard-floor guard, ``scripts/laptop_battery_guard.py::decide``.
"""
from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum

from orchestrator.verify_host_battery_config import (
    VerifyHostBatteryConfig,
    check_battery_thresholds,
)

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
