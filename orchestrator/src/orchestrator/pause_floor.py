"""Remembers when the fleet last resumed from a usage pause, so an age measured across the pause starts no earlier than the resume."""

from __future__ import annotations

from datetime import datetime


class PauseFloor:
    """Fed one observation of the fleet's pause state per pass; records the first running pass after each pause."""

    def __init__(self) -> None:
        self._paused = False
        self._resumed_at: datetime | None = None

    @property
    def resumed_at(self) -> datetime | None:
        return self._resumed_at

    def observe(self, *, paused: bool, now: datetime) -> bool:
        """False while the fleet is paused; the first running observation after a pause floors every age at *now*."""
        if paused:
            self._paused = True
            return False
        if self._paused:
            self._paused = False
            self._resumed_at = now
        return True
