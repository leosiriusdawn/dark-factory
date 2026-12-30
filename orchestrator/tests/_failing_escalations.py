"""An escalation queue that is down, for tests of what a failed filing leaves behind."""
from __future__ import annotations

from typing import Any

from _merge_lane_fakes import RecordingEscalations


class FailingEscalations(RecordingEscalations):
    """A ``RecordingEscalations`` whose every filing raises."""

    def submit(self, escalation: Any) -> None:
        raise RuntimeError('simulated escalation-queue outage')
