"""Text-free measurements the write-triage health record is derived from, kept in ``write_triage.db``.

Two kinds: how long an add or a decorated read took, and the largest number of
overdue repairs seen on each UTC day of an epoch. The store answers with the
values; every percentile over them is taken in ``maintenance/triage_health.py``.

``services/triage_store.py::TriageStore.measurements`` builds one of these over
its own units, so each call here is bounded and fails as the store's own do.
"""

from __future__ import annotations

import math
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from types import MappingProxyType

import aiosqlite
from shared.async_sqlite_base import AtomicConnection

from fused_memory.services.triage_store_schema import utc_stamp

#: Longer than one epoch can need its baseline: 7 days of baseline, 28 of enrolment, 2 of sweep
#: allowance and 3 of grace, plus slack.
LATENCY_RETENTION = timedelta(days=45)


class LatencyKind(StrEnum):
    #: One fresh add_memory call, end to end.
    ADD = 'add'
    #: What decoration added to one served reply that had no related note to consider.
    READ = 'read'
    #: The same for a reply that did consider one.
    READ_NOTED = 'read_noted'


@dataclass(frozen=True, slots=True)
class LatencySample:
    kind: LatencyKind
    at: datetime
    ms: float

    def __post_init__(self) -> None:
        if self.at.tzinfo is None:
            raise ValueError('a latency sample needs an aware instant')
        if not math.isfinite(self.ms) or self.ms < 0:
            raise ValueError(f'ms must be finite and non-negative; got {self.ms!r}')


class TriageMeasurements:
    def __init__(
        self,
        *,
        write: Callable[[str], AbstractAsyncContextManager[aiosqlite.Connection]],
        read: Callable[[str], AbstractAsyncContextManager[AtomicConnection]],
    ) -> None:
        self._write = write
        self._read = read

    async def record_latencies(self, samples: Sequence[LatencySample]) -> None:
        """Keep *samples*, forgetting any older than :data:`LATENCY_RETENTION` before the newest of them."""
        if not samples:
            return
        cutoff = utc_stamp(max(sample.at for sample in samples) - LATENCY_RETENTION)
        async with self._write('record_latencies') as unit:
            await unit.executemany(
                'INSERT INTO latency_samples (kind, at, ms) VALUES (?, ?, ?)',
                [(sample.kind.value, utc_stamp(sample.at), sample.ms) for sample in samples],
            )
            await unit.executemany(
                'DELETE FROM latency_samples WHERE kind = ? AND at < ?',
                [(kind.value, cutoff) for kind in LatencyKind],
            )

    async def latencies(
        self, kind: LatencyKind, *, since: datetime, before: datetime,
    ) -> tuple[float, ...]:
        """Every *kind* duration in milliseconds taken in ``[since, before)``, ascending."""
        window = (utc_stamp(since), utc_stamp(before))
        async with self._read('latencies') as access:
            rows = await access.read_all(
                'SELECT ms FROM latency_samples WHERE kind = ? AND at >= ? AND at < ? ORDER BY ms',
                (kind.value, *window),
            )
        return tuple(row['ms'] for row in rows)

    async def record_overdue_repair(self, epoch_id: str, overdue: int, *, at: datetime) -> None:
        """Raise the epoch's count for *at*'s UTC day to *overdue*, when that is larger."""
        if overdue < 0:
            raise ValueError(f'an overdue count is not negative; got {overdue}')
        stamp = utc_stamp(at)
        async with self._write('record_overdue_repair') as unit:
            await unit.execute(
                'INSERT INTO overdue_repair_days (epoch_id, day, overdue, sampled_at) VALUES (?, ?, ?, ?)'
                ' ON CONFLICT (epoch_id, day) DO UPDATE'
                ' SET overdue = excluded.overdue, sampled_at = excluded.sampled_at'
                ' WHERE excluded.overdue > overdue',
                (epoch_id, at.astimezone(UTC).date().isoformat(), overdue, stamp),
            )

    async def overdue_repair_days(self, epoch_id: str) -> Mapping[date, int]:
        """The largest count sampled on each UTC day of *epoch_id* that was sampled at all."""
        async with self._read('overdue_repair_days') as access:
            rows = await access.read_all(
                'SELECT day, overdue FROM overdue_repair_days WHERE epoch_id = ? ORDER BY day',
                (epoch_id,),
            )
        return MappingProxyType({date.fromisoformat(row['day']): row['overdue'] for row in rows})
