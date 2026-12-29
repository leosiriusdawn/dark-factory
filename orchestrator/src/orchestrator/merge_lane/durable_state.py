"""The merge lane's restart-durable scheduling state (task 11061; PRD ``plans/merge-pool-batches-prd.md`` L12, row κ).

The budgets the lane spends between landings and an operator's halt used to
live in process RAM, so every redeploy refunded the budgets and silently
lifted the halt.  :class:`LaneDurableState` keeps them in two JSON sidecars in
the project's guards directory
(``orchestrator/src/orchestrator/guard_state.py::guard_path``, part
``merge_lane``):

* ``lane_state.json`` is one :class:`~orchestrator.guard_state.PersistentMap`
  holding every per-subject budget counter (:class:`BudgetCounters`, one view
  per :class:`BudgetKind`).  A row untouched for
  :data:`MERGE_QUEUE_RESIDENCY_BOUND` drops on its own; each counter's clear
  points stay with the code that owns its budget.
* ``operator_halt.json`` holds the operator halt
  (:class:`PersistedOperatorHalt`) with no age bound, until the halt is
  lifted (``orchestrator/src/orchestrator/merge_lane/halt.py::HaltState.lane_halt_kind``
  says what lifts it).

A directory of ``None`` keeps everything in memory, which is what a bare
worker gets.
"""
from __future__ import annotations

import enum
import json
import logging
from collections.abc import Callable, Iterator, Mapping, MutableMapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TypeGuard

from orchestrator.guard_state import PersistentMap, guard_path
from orchestrator.merge_lane.halt import OperatorHalt

logger = logging.getLogger('orchestrator.merge_lane')

MERGE_QUEUE_RESIDENCY_BOUND = timedelta(days=7)
"""How long a per-subject marker or counter is remembered untouched: a
generous outer bound on a task's merge-queue residency, not a tuning dial,
since no marker may outlive its task."""

_OPERATOR_HALT_ROW = 'operator_halt'


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _is_count(value: object) -> TypeGuard[int]:
    """A budget count is a non-negative int; a bool is not one."""
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


class BudgetKind(enum.StrEnum):
    """Which budget a counter spends, and so what its subject is."""

    CONFLICT_BOUNCE = 'conflict_bounce'
    """Conflict bounces, per branch bare id."""

    LANDING_RETRY = 'landing_retry'
    """Lost CASes and gate rebases together (``CasCursor.spent``), per request id."""

    VERIFY_TIMEOUT = 'verify_timeout'
    """Consecutive post-merge verify timeouts, per task id."""

    VERIFY_FULL_DISK = 'verify_full_disk'
    """Full-disk verify retries, per task id."""


def _row_key(kind: BudgetKind, subject: str) -> str:
    """The opaque key of one counter's row; the row's value carries its fields."""
    return json.dumps([kind.value, subject])


def _counter_row(row: object, kind: BudgetKind) -> tuple[str, int] | None:
    """The (subject, count) a stored row holds for *kind*, or None for any other row."""
    if not isinstance(row, dict) or row.get('kind') != kind.value:
        return None
    subject, count = row.get('subject'), row.get('count')
    if not isinstance(subject, str) or not _is_count(count):
        return None
    return subject, count


class BudgetCounters(MutableMapping[str, int]):
    """One :class:`BudgetKind`'s counts, keyed by subject, over the lane's shared map.

    Every write persists.  A stored row of the wrong shape reads as absent.
    """

    def __init__(self, rows: PersistentMap, kind: BudgetKind) -> None:
        self._rows = rows
        self._kind = kind

    def __getitem__(self, subject: str) -> int:
        stored = _counter_row(self._rows.get(_row_key(self._kind, subject)), self._kind)
        if stored is None or stored[0] != subject:
            raise KeyError(subject)
        return stored[1]

    def __setitem__(self, subject: str, count: int) -> None:
        if not _is_count(count):
            raise ValueError(
                f'{self._kind.value} budget for {subject!r}:'
                f' a count is a non-negative int, not {count!r}',
            )
        self._rows[_row_key(self._kind, subject)] = {
            'kind': self._kind.value, 'subject': subject, 'count': count,
        }

    def __delitem__(self, subject: str) -> None:
        if subject not in self:
            raise KeyError(subject)
        del self._rows[_row_key(self._kind, subject)]

    def __iter__(self) -> Iterator[str]:
        stored = (_counter_row(row, self._kind) for row in list(self._rows.values()))
        return iter([row[0] for row in stored if row is not None])

    def __len__(self) -> int:
        return sum(1 for _ in self)


def _operator_halt_from_row(row: object) -> OperatorHalt:
    if not isinstance(row, Mapping):
        raise ValueError(f'the stored operator halt {row!r} is not a record')
    return OperatorHalt.from_wire(row)


class PersistedOperatorHalt:
    """The operator halt, kept with no age bound until it is cleared.

    Satisfies ``orchestrator/src/orchestrator/merge_lane/halt.py::OperatorHaltStore``.
    A malformed stored record is not restored: :meth:`load` warns and
    returns None, so a damaged file can never wedge the lane halted.
    """

    def __init__(self, path: Path | None, *, now: Callable[[], datetime]) -> None:
        self._path = path
        self._rows = PersistentMap(path, ttl=timedelta.max, now=now)

    def load(self) -> OperatorHalt | None:
        row = self._rows.get(_OPERATOR_HALT_ROW)
        if row is None:
            return None
        try:
            return _operator_halt_from_row(row)
        except ValueError as exc:
            logger.warning(
                'Merge queue operator halt in %s is malformed and is not restored: %s',
                self._path, exc,
            )
            return None

    def save(self, halt: OperatorHalt | None) -> None:
        """Keep *halt*, or clear the kept one when *halt* is None."""
        if halt is None:
            self._rows.pop(_OPERATOR_HALT_ROW, None)
        else:
            self._rows[_OPERATOR_HALT_ROW] = halt.to_wire()


def _sidecar(directory: Path | None, name: str) -> Path | None:
    return None if directory is None else directory / name


class LaneDurableState:
    """The merge lane's restart-durable state under one directory (None: in memory).

    *now* (default: the UTC wall clock) stamps every row and measures every
    age bound.  It is deliberately not the worker's ``ClockPort``: the stamps
    outlive the process and are aged by the next process's clock, so a fake
    worker clock does not move them.  A test that needs to age the state
    injects *now*.
    """

    def __init__(
        self, directory: Path | None, *, now: Callable[[], datetime] | None = None,
    ) -> None:
        clock = now or _utc_now
        self._rows = PersistentMap(
            _sidecar(directory, 'lane_state.json'),
            ttl=MERGE_QUEUE_RESIDENCY_BOUND,
            now=clock,
        )
        self.operator_halt = PersistedOperatorHalt(
            _sidecar(directory, 'operator_halt.json'), now=clock,
        )

    @classmethod
    def for_project(
        cls, project_root: str | Path | None, *, now: Callable[[], datetime] | None = None,
    ) -> LaneDurableState:
        """The state the lane of *project_root* keeps, in its guards directory."""
        return cls(guard_path(project_root, 'merge_lane'), now=now)

    def counters(self, kind: BudgetKind) -> BudgetCounters:
        return BudgetCounters(self._rows, kind)
