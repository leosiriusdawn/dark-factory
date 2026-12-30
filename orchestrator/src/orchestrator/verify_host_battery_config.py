"""The ``verify_host_battery`` config: when a remote verify host's battery bars it from new work."""
from __future__ import annotations

from typing import Self

from pydantic import BaseModel, Field, model_validator


def check_battery_thresholds(floor_percent: int, readmit_percent: int) -> None:
    if not 0 <= floor_percent <= readmit_percent <= 100:
        raise ValueError(
            'battery thresholds must satisfy 0 <= floor_percent <= readmit_percent <= 100, '
            f'got floor_percent={floor_percent}, readmit_percent={readmit_percent}'
        )


class VerifyHostBatteryConfig(BaseModel):
    """Battery admission for remote verify hosts (task 9050).

    A reached remote whose battery is Discharging below ``floor_percent`` takes
    no new verify; it is readmitted at ``readmit_percent``, or once Charging or
    Full at ``floor_percent`` or above. 0/0 turns the gate off. In-flight
    verifies are never cancelled: the laptop's own guard (task 9051) owns the
    hard floor.
    """

    floor_percent: int = Field(
        default=40,
        description='A remote Discharging below this battery percentage takes no new verify.',
    )
    readmit_percent: int = Field(
        default=60,
        description=(
            'A battery-benched remote is readmitted at this percentage, or once '
            'Charging/Full at floor_percent or above.'
        ),
    )

    @model_validator(mode='after')
    def _thresholds_ordered(self) -> Self:
        check_battery_thresholds(self.floor_percent, self.readmit_percent)
        return self
