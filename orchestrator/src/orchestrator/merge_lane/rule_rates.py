"""The batch rule's rates, fitted to the lane's own rows (plans/merge-pool-batches-prd.md 6.5).

Three kinds of events-db row feed the fit. ``merge_batch_state`` rows give
each request's outcome with the kind it had, and the red batches sent to the
fallback without a scan. ``merge_scan`` rows give each scan's trees and
whether it fell back. ``merge_observation`` rows give each verdict's evidence
and duration. ``rate_row`` decodes one row into the typed row the fit reads,
``RateRows`` keeps the newest of each, and ``fit_rates`` moves each rate from
its start toward the rows as trials accumulate.
"""
from __future__ import annotations

import logging
import math
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from statistics import fmean
from typing import Any, Protocol, TypeVar

from shared.merge_evidence import Evidence, VerdictFacts

from orchestrator.event_store import EventType
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane import wire
from orchestrator.merge_lane.batch_rule import Kind, RateCounts, Rates
from orchestrator.merge_lane.batch_state import RowChange, read_change_row
from orchestrator.merge_lane.culprit_scan import MemberVerdict
from orchestrator.merge_lane.scan_lane import ScanEnd, read_merge_scan

logger = logging.getLogger('orchestrator.merge_lane')

__all__ = [
    'FALLBACK_ROWS',
    'MIN_TREES',
    'OBSERVATION_ROWS',
    'OUTCOME_ROWS',
    'RATE_EVENT_TYPES',
    'REFRESH_LIMIT',
    'SCAN_ROWS',
    'SEED_BATCH_STATE_ROWS',
    'FallbackRow',
    'ObservationRow',
    'OutcomeRow',
    'RateRow',
    'RateRowStore',
    'RateRows',
    'RateWindow',
    'ScanRow',
    'fit_rates',
    'lane_rates',
    'rate_row',
    'start_rates',
]

#: The newest rows of each kind the fit reads.
OUTCOME_ROWS = 600
FALLBACK_ROWS = 300
SCAN_ROWS = 150
OBSERVATION_ROWS = 300
#: Scanned trees the tree cost needs before it moves from its start.
MIN_TREES = 20
#: Rows one refresh reads; a read this full reseeds the window from the newest rows.
REFRESH_LIMIT = 1000
#: ``merge_batch_state`` rows a seed reads; the outcome and fallback windows are cut from them.
SEED_BATCH_STATE_ROWS = 5000


@dataclass(frozen=True)
class OutcomeRow:
    """A request's outcome with the kind it had: defective when blocked or convicted."""

    kind: Kind
    defective: bool


@dataclass(frozen=True)
class FallbackRow:
    """A red batch's members sent to the fallback without a scan, and whether scanning was on."""

    observation_id: str
    scanning: bool


@dataclass(frozen=True)
class ScanRow:
    """A scan of a red batch: whether any of it fell back, and each tree's seconds."""

    observation_id: str
    fell_back: bool
    tree_secs: tuple[float, ...]


@dataclass(frozen=True)
class ObservationRow:
    """A verify's verdict: its evidence and how long it held the lane."""

    observation_id: str
    evidence: Evidence
    duration_secs: float


RateRow = OutcomeRow | FallbackRow | ScanRow | ObservationRow
_R = TypeVar('_R', OutcomeRow, FallbackRow, ScanRow, ObservationRow)


def _newest(kept: tuple[_R, ...], rows: Sequence[RateRow], kind: type[_R], cap: int) -> tuple[_R, ...]:
    return (kept + tuple(row for row in rows if isinstance(row, kind)))[-cap:]


@dataclass(frozen=True)
class RateRows:
    """The newest rows of each kind, oldest first."""

    outcomes: tuple[OutcomeRow, ...] = ()
    fallbacks: tuple[FallbackRow, ...] = ()
    scans: tuple[ScanRow, ...] = ()
    observations: tuple[ObservationRow, ...] = ()

    def appended(self, rows: Iterable[RateRow]) -> RateRows:
        """These rows with *rows* after them, each kind cut to its newest."""
        added = tuple(rows)
        return RateRows(
            outcomes=_newest(self.outcomes, added, OutcomeRow, OUTCOME_ROWS),
            fallbacks=_newest(self.fallbacks, added, FallbackRow, FALLBACK_ROWS),
            scans=_newest(self.scans, added, ScanRow, SCAN_ROWS),
            observations=_newest(self.observations, added, ObservationRow, OBSERVATION_ROWS),
        )


# ---------------------------------------------------------------------------
# The fit
# ---------------------------------------------------------------------------


def _shrunk(events: int, trials: int, start: float, weight: int) -> float:
    """The observed share, pulled toward *start* as if *weight* trials had shown it."""
    return (events + weight * start) / (trials + weight)


def _fell_back(rows: RateRows) -> tuple[bool, ...]:
    """For each red batch scanned or sent to the fallback while scanning, whether it fell back."""
    scanned: dict[str, bool] = {}
    for scan in rows.scans:
        scanned[scan.observation_id] = scanned.get(scan.observation_id, False) or scan.fell_back
    sent_back = {row.observation_id for row in rows.fallbacks if row.scanning}
    red = dict.fromkeys(row.observation_id for row in rows.observations if row.evidence is Evidence.RED)
    return tuple(scanned.get(obs, True) for obs in red if obs in scanned or obs in sent_back)


def _tree_cost(trees: Sequence[float], observations: Sequence[ObservationRow], start: float) -> float:
    """Mean scanned-tree seconds over mean passed-verify seconds, once MIN_TREES trees and a passed verify exist."""
    passed = [
        row.duration_secs for row in observations
        if row.evidence is Evidence.PASS and 0 < row.duration_secs < math.inf
    ]
    if len(trees) < MIN_TREES or not passed:
        return start
    return fmean(trees) / fmean(passed)


def fit_rates(rows: RateRows, *, start: Rates, prior_weight: int) -> Rates:
    """Each rate moved from *start* toward *rows*; it is halfway there after *prior_weight* trials."""
    new = [row.defective for row in rows.outcomes if row.kind is Kind.NEW]
    cleared = [row.defective for row in rows.outcomes if row.kind is Kind.CLEARED]
    fell_back = _fell_back(rows)
    trees = [secs for scan in rows.scans for secs in scan.tree_secs]
    return Rates(
        defect_rate=_shrunk(sum(new), len(new), start.defect_rate, prior_weight),
        cleared_defect_rate=_shrunk(sum(cleared), len(cleared), start.cleared_defect_rate, prior_weight),
        unscannable_share=_shrunk(sum(fell_back), len(fell_back), start.unscannable_share, prior_weight),
        scan_tree_cost=_tree_cost(trees, rows.observations, start.scan_tree_cost),
        n=RateCounts(
            defect_rate=len(new), cleared_defect_rate=len(cleared),
            unscannable_share=len(fell_back), scan_tree_cost=len(trees),
        ),
    )


def start_rates(settings: MergeEvidenceConfig) -> Rates:
    return Rates(
        defect_rate=settings.start_defect_rate,
        cleared_defect_rate=settings.start_cleared_defect_rate,
        unscannable_share=settings.start_unscannable_share,
        scan_tree_cost=settings.start_scan_tree_cost,
        n=RateCounts(defect_rate=0, cleared_defect_rate=0, unscannable_share=0, scan_tree_cost=0),
    )


def lane_rates(rows: RateRows, settings: MergeEvidenceConfig) -> Rates:
    """The rates the lane uses: fitted to *rows*, or the start when ``fit_rates`` is off."""
    start = start_rates(settings)
    if not settings.fit_rates:
        return start
    return fit_rates(rows, start=start, prior_weight=settings.rate_prior_weight)


# ---------------------------------------------------------------------------
# Decoding one events-db row
# ---------------------------------------------------------------------------

_DEFECTIVE: Mapping[RowChange, bool] = {
    RowChange.LANDED: False,
    RowChange.BLOCKED: True,
    RowChange.CONVICTED: True,
}


def _batch_state_row(data: object) -> RateRow | None:
    row = read_change_row(data)
    if row.change is RowChange.CLEARED:
        return OutcomeRow(kind=Kind.NEW, defective=False) if row.kind is Kind.NEW else None
    if row.change in _DEFECTIVE and row.kind is not None:
        return OutcomeRow(kind=row.kind, defective=_DEFECTIVE[row.change])
    if row.red_set is not None and row.scanning is not None:
        return FallbackRow(row.red_set, row.scanning)
    return None


def _scan_row(data: object) -> ScanRow:
    record = read_merge_scan(data)
    verdicts = () if record.verdict is None else tuple(record.verdict.members.values())
    return ScanRow(
        observation_id=record.observation_id,
        fell_back=record.outcome is ScanEnd.ABANDONED or MemberVerdict.FALLBACK in verdicts,
        tree_secs=record.tree_secs,
    )


def _observation_row(data: object) -> ObservationRow:
    row = wire.mapping(data, '')
    facts = VerdictFacts.from_event_data(wire.field(row, '', 'facts', dict))
    return ObservationRow(
        observation_id=wire.field(row, '', 'observation_id', str),
        evidence=facts.evidence,
        duration_secs=facts.duration_secs,
    )


_DECODERS: Mapping[str, Callable[[object], RateRow | None]] = {
    EventType.merge_batch_state.value: _batch_state_row,
    EventType.merge_scan.value: _scan_row,
    EventType.merge_observation.value: _observation_row,
}

#: The event types the fit reads.
RATE_EVENT_TYPES = (EventType.merge_batch_state, EventType.merge_scan, EventType.merge_observation)


def rate_row(event: Mapping[str, Any]) -> RateRow | None:
    """The typed row of one events-db row, or None when it is not one the fit reads.

    A malformed row of a type the fit reads raises ``MergeEvidenceDecodeError`` naming the field.
    """
    decode = _DECODERS.get(event.get('event_type', ''))
    if decode is None:
        return None
    return decode(event.get('data'))


# ---------------------------------------------------------------------------
# The window over the events db
# ---------------------------------------------------------------------------


class RateRowStore(Protocol):
    """Where the rows are read from; ``EventStore`` is one."""

    def fetch_recent_events_by_type(self, event_type: EventType, *, limit: int) -> list[dict]: ...

    def fetch_newest(self, event_type: EventType) -> dict | None: ...

    def fetch_events_after(
        self, event_types: Collection[EventType], after_id: int, limit: int,
    ) -> list[dict]: ...


_SEED_LIMITS = (
    (EventType.merge_batch_state, SEED_BATCH_STATE_ROWS),
    (EventType.merge_scan, SCAN_ROWS),
    (EventType.merge_observation, OBSERVATION_ROWS),
)


class _SeedReadFailed(Exception):
    """A seed's read of the newest rows of one type answered none, though rows of it exist."""


def _newest_rows(store: RateRowStore, event_type: EventType, limit: int) -> list[dict]:
    """The newest *limit* rows of *event_type*; raises when the read failed.

    ``fetch_recent_events_by_type`` answers a failed read with no rows, so no
    rows is confirmed with ``fetch_newest``, which raises on a failed read.
    """
    events = store.fetch_recent_events_by_type(event_type, limit=limit)
    if not events and store.fetch_newest(event_type) is not None:
        raise _SeedReadFailed(f'reading the newest {event_type.value} rows answered none, though there are some')
    return events


def _decoded(events: Iterable[Mapping[str, Any]]) -> list[RateRow]:
    """The typed rows of *events*; an undecodable one is skipped, with one warning for all of them."""
    rows: list[RateRow] = []
    skipped = 0
    for event in events:
        try:
            row = rate_row(event)
        except ValueError:
            skipped += 1
            continue
        if row is not None:
            rows.append(row)
    if skipped:
        logger.warning('merge rate window: skipped %d rows that could not be decoded', skipped)
    return rows


class RateWindow:
    """The one owner of the rows the batch rule's rates are fitted over, pulled from the events db.

    ``refresh`` seeds the window from the newest rows of each kind, then appends
    the rows written after the last id it saw; it never raises. A seed one of
    whose reads failed is dropped whole, and the next refresh seeds again.
    ``rates`` is a pure fit over the window with the live settings.
    """

    def __init__(self, *, store: RateRowStore | None, settings: MergeEvidenceConfig) -> None:
        self._store = store
        self._settings = settings
        self._rows = RateRows()
        self._last_id: int | None = None

    @property
    def rates(self) -> Rates:
        return lane_rates(self._rows, self._settings)

    def refresh(self) -> None:
        if self._store is None:
            return
        try:
            self._read(self._store)
        except Exception:
            logger.warning('merge rate window: reading rows raised; the rates keep their window', exc_info=True)

    def _read(self, store: RateRowStore) -> None:
        if self._last_id is None:
            self._seed(store)
            return
        events = store.fetch_events_after(RATE_EVENT_TYPES, self._last_id, REFRESH_LIMIT)
        if len(events) >= REFRESH_LIMIT:
            self._seed(store)
            return
        self._rows = self._rows.appended(_decoded(events))
        self._last_id = max((int(event['id']) for event in events), default=self._last_id)

    def _seed(self, store: RateRowStore) -> None:
        events = sorted(
            (event for event_type, limit in _SEED_LIMITS for event in _newest_rows(store, event_type, limit)),
            key=lambda event: int(event['id']),
        )
        self._rows = RateRows().appended(_decoded(events))
        self._last_id = int(events[-1]['id']) if events else 0
