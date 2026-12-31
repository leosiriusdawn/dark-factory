"""How long adds and decorated reads take, noted on the request path and written by the rollout's worker (PRD write-triage-shadow §6).

A request only appends to a bounded buffer: it never waits on the store and
never sees a fault from here. :meth:`LatencyLog.flush` writes the buffer to
``services/triage_measurements.py``. A crash loses what no flush has written.
"""

from __future__ import annotations

import logging
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from itertools import islice

from fused_memory.services.triage_measurements import LatencyKind, LatencySample, TriageMeasurements

logger = logging.getLogger(__name__)

_MS_PER_SECOND = 1000.0


@dataclass(frozen=True, slots=True)
class LatencyStatus:
    #: Samples no flush has written yet.
    buffered: int
    #: Samples lost since construction: the buffer was full, or one could not be made.
    dropped: int


class LatencyLog:
    def __init__(
        self,
        measurements: TriageMeasurements,
        *,
        clock: Callable[[], datetime],
        timer: Callable[[], float] = time.perf_counter,
        capacity: int = 4096,
    ) -> None:
        self._measurements = measurements
        self._clock = clock
        self._timer = timer
        self._capacity = capacity
        self._buffer: deque[LatencySample] = deque()
        self._dropped = 0

    def now(self) -> float:
        """A start mark for one ``note_*`` call, in seconds on this log's timer."""
        return self._timer()

    def note_add(self, since: float) -> None:
        """One add_memory call that began at *since* and is about to answer. Never raises."""
        self._note(LatencyKind.ADD, since)

    def note_read(self, since: float, *, noted: bool) -> None:
        """One reply whose decoration began at *since*; *noted* when it considered a related note. Never raises."""
        self._note(LatencyKind.READ_NOTED if noted else LatencyKind.READ, since)

    def _note(self, kind: LatencyKind, since: float) -> None:
        if len(self._buffer) >= self._capacity:
            self._dropped += 1
            return
        try:
            sample = LatencySample(kind, self._clock(), (self._timer() - since) * _MS_PER_SECOND)
        except Exception:  # a lost sample must not cost the request it measured
            logger.warning('triage latency: a %s sample could not be made and is dropped', kind, exc_info=True)
            self._dropped += 1
            return
        self._buffer.append(sample)

    async def flush(self) -> int:
        """Write the buffered samples and return how many; a store failure propagates and keeps them buffered."""
        batch = tuple(self._buffer)
        if not batch:
            return 0
        await self._measurements.record_latencies(batch)
        self._buffer = deque(islice(self._buffer, len(batch), None))
        return len(batch)

    def status(self) -> LatencyStatus:
        return LatencyStatus(buffered=len(self._buffer), dropped=self._dropped)
