"""A scripted ``FreeSpaceProbe`` for the pre-verify disk guard's tests.

The probe's contract is ``orchestrator/src/orchestrator/merge_lane/ports.py::FreeSpaceProbe``.
"""

from __future__ import annotations

from collections import deque
from pathlib import Path


class ScriptedFreeSpace:
    """Answers each probe with the next scripted reading; the last one repeats.

    A reading is a free-byte count, or an ``OSError`` the probe raises as an
    unreadable volume does. Every probed path is kept in ``probed``.
    """

    def __init__(self, *readings: int | OSError) -> None:
        if not readings:
            raise ValueError('ScriptedFreeSpace needs at least one reading')
        self._readings: deque[int | OSError] = deque(readings)
        self.probed: list[Path] = []

    def __call__(self, path: Path, /) -> int:
        self.probed.append(path)
        reading = self._readings.popleft() if len(self._readings) > 1 else self._readings[0]
        if isinstance(reading, OSError):
            raise reading
        return reading
