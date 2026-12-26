"""The merge lane's restart-durable scheduling state (task 11061; PRD ``plans/merge-pool-batches-prd.md`` L12, row κ).

The budgets the lane spends between landings, the recent-verify window its
probe placement reads, and an operator's halt used to live in process RAM, so
every redeploy refunded the budgets, forgot the flake signal and silently
lifted the halt.  :class:`LaneDurableState` keeps them in two JSON sidecars in
the project's guards directory
(``orchestrator/src/orchestrator/guard_state.py::guard_path``, part
``merge_lane``):

* ``lane_state.json`` is one :class:`~orchestrator.guard_state.PersistentMap`
  holding every per-subject budget counter (:class:`BudgetCounters`, one view
  per :class:`BudgetKind`) and the recent-verify window
  (:class:`ProbeHistory`).  A row untouched for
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

import collections
import dataclasses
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

RECENT_VERIFY_MAX_AGE = timedelta(hours=8)
"""The oldest verify outcome a restart loads into the recent-verify window:
older flakiness says nothing about the host the lane starts on."""

_PROBE_HISTORY_ROW = 'probe_history'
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

    VERIFY_NARROWED_RETRY = 'verify_narrowed_retry'
    """Narrowed post-merge verify retries, per task id."""

    CHAIN_GENERATION = 'chain_generation'
    """Auto-chained generations, per branch."""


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


@dataclasses.dataclass(frozen=True)
class _VerifyOutcome:
    passed: bool
    at: datetime

    def to_wire(self) -> dict[str, object]:
        return {'passed': self.passed, 'at': self.at.isoformat()}


def _outcome_from_wire(entry: object) -> _VerifyOutcome | None:
    """One stored outcome, or None when it is malformed or naively stamped."""
    if not isinstance(entry, dict):
        return None
    passed, at = entry.get('passed'), entry.get('at')
    if not isinstance(passed, bool) or not isinstance(at, str):
        return None
    try:
        stamped = datetime.fromisoformat(at)
    except ValueError:
        return None
    return _VerifyOutcome(passed, stamped) if stamped.tzinfo is not None else None


def _stored_outcomes(row: object) -> list[_VerifyOutcome]:
    """The stored window's well-formed outcomes; a window that is not a list holds none."""
    entries = row.get('outcomes') if isinstance(row, dict) else None
    if not isinstance(entries, list):
        return []
    loaded = (_outcome_from_wire(entry) for entry in entries)
    return [outcome for outcome in loaded if outcome is not None]


def _stored_round(row: object) -> int:
    value = row.get('round') if isinstance(row, dict) else None
    return value if _is_count(value) else 0


class ProbeHistory:
    """The recent-verify window and the speculation probe's round counter.

    A restart loads the newest *window* outcomes no older than
    :data:`RECENT_VERIFY_MAX_AGE`, and the round where the last process left
    it.  Every :meth:`record` and :meth:`take_round` persists.
    """

    def __init__(self, rows: PersistentMap, *, window: int, now: Callable[[], datetime]) -> None:
        self._rows = rows
        self._now = now
        self._window = window
        stored = rows.get(_PROBE_HISTORY_ROW)
        oldest_kept = now() - RECENT_VERIFY_MAX_AGE
        self._outcomes: collections.deque[_VerifyOutcome] = collections.deque(
            (o for o in _stored_outcomes(stored) if o.at >= oldest_kept), maxlen=window,
        )
        self._round = _stored_round(stored)

    @property
    def window(self) -> int:
        return self._window

    @property
    def probe_round(self) -> int:
        """The round :meth:`take_round` hands out next."""
        return self._round

    def record(self, passed: bool) -> None:
        """Add one verify outcome, evicting the oldest past the window."""
        self._outcomes.append(_VerifyOutcome(passed, self._now()))
        self._write()

    def fail_rate(self) -> float | None:
        """Failed over recorded outcomes, or None before any is recorded."""
        if not self._outcomes:
            return None
        return sum(1 for o in self._outcomes if not o.passed) / len(self._outcomes)

    def take_round(self) -> int:
        """The current probe round; the next call gets the one after it."""
        current = self._round
        self._round += 1
        self._write()
        return current

    def to_wire(self) -> dict[str, object]:
        return {
            'outcomes': [o.passed for o in self._outcomes],
            'fail_rate': self.fail_rate(),
            'probe_round': self._round,
        }

    def _write(self) -> None:
        self._rows[_PROBE_HISTORY_ROW] = {
            'outcomes': [o.to_wire() for o in self._outcomes], 'round': self._round,
        }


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
        self._now = now or _utc_now
        self._rows = PersistentMap(
            _sidecar(directory, 'lane_state.json'),
            ttl=MERGE_QUEUE_RESIDENCY_BOUND,
            now=self._now,
        )
        self.operator_halt = PersistedOperatorHalt(
            _sidecar(directory, 'operator_halt.json'), now=self._now,
        )

    @classmethod
    def for_project(
        cls, project_root: str | Path | None, *, now: Callable[[], datetime] | None = None,
    ) -> LaneDurableState:
        """The state the lane of *project_root* keeps, in its guards directory."""
        return cls(guard_path(project_root, 'merge_lane'), now=now)

    def counters(self, kind: BudgetKind) -> BudgetCounters:
        return BudgetCounters(self._rows, kind)

    def probe_history(self, *, window: int) -> ProbeHistory:
        return ProbeHistory(self._rows, window=window, now=self._now)
