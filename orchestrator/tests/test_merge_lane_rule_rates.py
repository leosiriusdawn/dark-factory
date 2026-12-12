"""The batch rule's rates, fitted to the lane's rows (plans/merge-pool-batches-prd.md 6.5, row 46)."""
from __future__ import annotations

import json
import logging
import math
import sqlite3
from collections.abc import Collection
from pathlib import Path
from typing import Any

import pytest
from _merge_lane_fakes import RecordingEscalations
from shared.merge_evidence import Check, CheckKind, Evidence, FailingChecks, VerdictFacts

from orchestrator.event_store import EventStore, EventType
from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane.batch_rule import Kind, RateCounts, Rates
from orchestrator.merge_lane.batch_state import AloneReason, BatchState
from orchestrator.merge_lane.culprit_scan import (
    MemberVerdict,
    ScanInput,
    ScanMember,
    ScanOutcome,
    ScanVerdict,
    TreeRun,
)
from orchestrator.merge_lane.observation import write_merge_observation
from orchestrator.merge_lane.ports import escalation_port
from orchestrator.merge_lane.rule_rates import (
    FALLBACK_ROWS,
    OBSERVATION_ROWS,
    OUTCOME_ROWS,
    REFRESH_LIMIT,
    SCAN_ROWS,
    FallbackRow,
    ObservationRow,
    OutcomeRow,
    RateRows,
    RateWindow,
    ScanRow,
    fit_rates,
    lane_rates,
    start_rates,
)
from orchestrator.merge_lane.scan_lane import ScanEnd, merge_scan_data

_START = start_rates(MergeEvidenceConfig())
_W = 20


def _passed(index: int, secs: float = 1800.0) -> ObservationRow:
    return ObservationRow(observation_id=f'pass-{index}', evidence=Evidence.PASS, duration_secs=secs)


def _trees(count: int, secs: float = 30.0) -> ScanRow:
    return ScanRow(observation_id='scanned', fell_back=False, tree_secs=(secs,) * count)


def _fit(rows: RateRows) -> Rates:
    return fit_rates(rows, start=_START, prior_weight=_W)


class TestFitRates:
    def test_row_46_the_rates_move_from_the_start_toward_the_rows(self) -> None:
        outcomes = (
            (OutcomeRow(kind=Kind.NEW, defective=True),) * 10
            + (OutcomeRow(kind=Kind.NEW, defective=False),) * 40
            + (OutcomeRow(kind=Kind.CLEARED, defective=False),) * 30
        )
        rows = RateRows(
            outcomes=outcomes, fallbacks=(), scans=(_trees(30),),
            observations=tuple(_passed(i) for i in range(5)),
        )
        rates = _fit(rows)
        assert rates.defect_rate == pytest.approx((10 + _W * 0.14) / (50 + _W))
        assert rates.cleared_defect_rate == pytest.approx((0 + _W * 0.01) / (30 + _W))
        assert rates.scan_tree_cost == pytest.approx(30 / 1800)
        assert rates.unscannable_share == pytest.approx(0.15)
        assert rates.n == RateCounts(defect_rate=50, cleared_defect_rate=30, unscannable_share=0, scan_tree_cost=30)

    def test_the_start_with_no_rows(self) -> None:
        assert _fit(RateRows()) == _START

    def test_the_tree_cost_stays_at_the_start_below_twenty_trees(self) -> None:
        rows = RateRows(scans=(_trees(19),), observations=(_passed(0),))
        assert _fit(rows).scan_tree_cost == _START.scan_tree_cost

    def test_the_tree_cost_is_mean_tree_over_mean_passed_verify_at_twenty(self) -> None:
        scans = (
            ScanRow(observation_id='a', fell_back=False, tree_secs=(10.0,) * 10),
            ScanRow(observation_id='b', fell_back=True, tree_secs=(50.0,) * 10),
        )
        rows = RateRows(scans=scans, observations=(_passed(0, 1000.0), _passed(1, 3000.0)))
        assert _fit(rows).scan_tree_cost == pytest.approx(30 / 2000)

    def test_the_tree_cost_stays_at_the_start_with_no_passed_verify(self) -> None:
        observations = (
            ObservationRow(observation_id='none', evidence=Evidence.NONE, duration_secs=900.0),
            ObservationRow(observation_id='red', evidence=Evidence.RED, duration_secs=900.0),
        )
        rows = RateRows(scans=(_trees(40),), observations=observations)
        assert _fit(rows).scan_tree_cost == _START.scan_tree_cost

    def test_a_passed_verify_without_finite_seconds_does_not_divide_the_tree_cost(self) -> None:
        observations = (_passed(0, 600.0), _passed(1, math.inf), _passed(2, math.nan))
        rows = RateRows(scans=(_trees(20, 60.0),), observations=observations)
        assert _fit(rows).scan_tree_cost == pytest.approx(60 / 600)

    def test_only_passed_verifies_divide_the_tree_cost(self) -> None:
        observations = (
            _passed(0, 600.0),
            ObservationRow(observation_id='none', evidence=Evidence.NONE, duration_secs=1.0),
            ObservationRow(observation_id='red', evidence=Evidence.RED, duration_secs=5.0),
        )
        rows = RateRows(scans=(_trees(20, 60.0),), observations=observations)
        assert _fit(rows).scan_tree_cost == pytest.approx(60 / 600)

    def test_the_unscannable_share_counts_red_batches_that_had_a_scan_or_were_sent_back_while_scanning(self) -> None:
        def red(observation_id: str) -> ObservationRow:
            return ObservationRow(observation_id=observation_id, evidence=Evidence.RED, duration_secs=60.0)

        rows = RateRows(
            observations=(
                red('scanned-fell-back'), red('scanned-settled'), red('sent-back-scanning'),
                red('sent-back-not-scanning'), red('untouched'),
                ObservationRow(observation_id='no-evidence', evidence=Evidence.NONE, duration_secs=60.0),
            ),
            scans=(
                ScanRow(observation_id='scanned-fell-back', fell_back=True, tree_secs=()),
                ScanRow(observation_id='scanned-settled', fell_back=False, tree_secs=()),
            ),
            fallbacks=(
                FallbackRow(observation_id='sent-back-scanning', scanning=True),
                FallbackRow(observation_id='sent-back-scanning', scanning=True),
                FallbackRow(observation_id='sent-back-not-scanning', scanning=False),
                FallbackRow(observation_id='no-evidence', scanning=True),
            ),
        )
        rates = _fit(rows)
        assert rates.unscannable_share == pytest.approx((2 + _W * 0.15) / (3 + _W))
        assert rates.n.unscannable_share == 3


class TestStartAndLaneRates:
    def test_start_rates_read_the_start_leaves_with_no_counts(self) -> None:
        settings = MergeEvidenceConfig(
            start_defect_rate=0.2, start_cleared_defect_rate=0.03,
            start_unscannable_share=0.4, start_scan_tree_cost=0.1,
        )
        assert start_rates(settings) == Rates(
            defect_rate=0.2, cleared_defect_rate=0.03, unscannable_share=0.4, scan_tree_cost=0.1,
            n=RateCounts(defect_rate=0, cleared_defect_rate=0, unscannable_share=0, scan_tree_cost=0),
        )

    _ROWS = RateRows(outcomes=(OutcomeRow(kind=Kind.NEW, defective=True),) * 30)

    def test_fit_rates_false_pins_the_start(self) -> None:
        settings = MergeEvidenceConfig(fit_rates=False)
        assert lane_rates(self._ROWS, settings) == start_rates(settings)

    def test_otherwise_the_rows_are_fitted_with_the_configured_weight(self) -> None:
        settings = MergeEvidenceConfig(rate_prior_weight=10)
        rates = lane_rates(self._ROWS, settings)
        assert rates == fit_rates(self._ROWS, start=start_rates(settings), prior_weight=10)
        assert rates.defect_rate == pytest.approx((30 + 10 * 0.14) / (30 + 10))


class TestRateRowsWindow:
    def test_appended_keeps_only_the_newest_rows_of_each_kind(self) -> None:
        empty = RateRows()
        rows = (
            [OutcomeRow(kind=Kind.CLEARED, defective=False)] * 10
            + [OutcomeRow(kind=Kind.NEW, defective=False)] * OUTCOME_ROWS
            + [FallbackRow(observation_id=f'f{i}', scanning=True) for i in range(FALLBACK_ROWS + 10)]
            + [ScanRow(observation_id=f's{i}', fell_back=False, tree_secs=()) for i in range(SCAN_ROWS + 10)]
            + [
                ObservationRow(observation_id=f'o{i}', evidence=Evidence.PASS, duration_secs=1.0)
                for i in range(OBSERVATION_ROWS + 10)
            ]
        )
        window = empty.appended(rows)
        assert empty == RateRows()
        assert (OUTCOME_ROWS, FALLBACK_ROWS, SCAN_ROWS, OBSERVATION_ROWS) == (600, 300, 150, 300)
        assert window.outcomes == (OutcomeRow(kind=Kind.NEW, defective=False),) * OUTCOME_ROWS
        assert [f.observation_id for f in window.fallbacks] == [f'f{i}' for i in range(10, FALLBACK_ROWS + 10)]
        assert [s.observation_id for s in window.scans] == [f's{i}' for i in range(10, SCAN_ROWS + 10)]
        assert [o.observation_id for o in window.observations] == [f'o{i}' for i in range(10, OBSERVATION_ROWS + 10)]

    def test_appending_to_a_window_drops_its_oldest_first(self) -> None:
        first = RateRows().appended([FallbackRow(observation_id=f'a{i}', scanning=True) for i in range(FALLBACK_ROWS)])
        second = first.appended([FallbackRow(observation_id='b', scanning=False)])
        assert second.fallbacks[0].observation_id == 'a1'
        assert second.fallbacks[-1] == FallbackRow(observation_id='b', scanning=False)
        assert len(first.fallbacks) == FALLBACK_ROWS


# ---------------------------------------------------------------------------
# RateWindow over a real events db, its rows written by the lane's own writers
# ---------------------------------------------------------------------------

_NOW = 1_800_000_000.0
_CHECK = Check(kind=CheckKind.TEST, module=None, test_id='tests/test_x.py::test_y')
_RED = VerdictFacts(
    evidence=Evidence.RED, no_evidence=None,
    failing=FailingChecks(checks=(_CHECK,), complete=True, blocker=None),
    duration_secs=60.0, host='local',
)
_PASS = VerdictFacts(evidence=Evidence.PASS, no_evidence=None, failing=None, duration_secs=1800.0, host='local')
_SETTINGS = MergeEvidenceConfig()


def _batch_state(store: Any) -> BatchState:
    return BatchState(
        store=store, escalations=escalation_port(RecordingEscalations()), settings=_SETTINGS, now=lambda: _NOW,
    )


class _MemoryEvents:
    """An events db in memory, read as EventStore reads it.

    The volume tests write hundreds of rows; EventStore commits each durably,
    at about 25 ms a row, so they write through the real BatchState into this.
    """

    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []

    def emit_checked(self, event_type: EventType, *, data: dict | None = None) -> bool:
        self.events.append({
            'id': len(self.events) + 1, 'event_type': event_type.value, 'data': json.loads(json.dumps(data or {})),
        })
        return True

    def fetch_newest(self, event_type: EventType) -> dict | None:
        return next((e for e in reversed(self.events) if e['event_type'] == event_type.value), None)

    def fetch_events_after(self, event_types: Collection[EventType], after_id: int, limit: int) -> list[dict]:
        wanted = {t.value for t in event_types}
        return [e for e in self.events if e['event_type'] in wanted and e['id'] > after_id][:limit]

    def fetch_recent_events_by_type(self, event_type: EventType, *, limit: int) -> list[dict]:
        return [e for e in self.events if e['event_type'] == event_type.value][-limit:]


def _landed(state: BatchState, count: int, prefix: str = 'l') -> None:
    for i in range(count):
        state.note_outcome(f'{prefix}{i}', landed=True)


def _blocked(state: BatchState, count: int) -> None:
    for i in range(count):
        state.note_blocked(f'b{i}')


class _Rows:
    """An events db and the lane's writers over it."""

    def __init__(self, tmp_path: Path) -> None:
        self.store = EventStore(tmp_path / 'events.db', 'run')
        self.state = _batch_state(self.store)

    def observe(self, facts: VerdictFacts) -> str:
        observation_id = write_merge_observation(
            self.store, task_id='t1', request_id='r-owner', merge_commit='m1', tree=None, facts=facts,
            rule_plan=None,
        )
        assert observation_id is not None
        return observation_id

    def scan(self, observation_id: str, *, trees: int, secs: float) -> None:
        scan = ScanInput(
            observation_id=observation_id, root_commit='root', base_commit='root', tip_commit='tip',
            members=(ScanMember(request_id='s1', tip='t', own_tree='tree-s1'),),
            checks=(_CHECK,), complete=True,
        )
        runs = [
            TreeRun(tree=f'tree-{i}', statuses={}, confirm={}, failure=None, secs=secs, problem=None)
            for i in range(trees)
        ]
        verdict = ScanVerdict(
            outcome=ScanOutcome.ATTRIBUTED, members={'s1': MemberVerdict.CLEARED}, culprit_checks={},
        )
        self.store.emit_checked(EventType.merge_scan, data=merge_scan_data(
            scan, outcome=ScanEnd.APPLIED, reason=None, runs=runs, verdict=verdict, waited_secs=None, probe=False,
        ))

    def a_mix(self) -> RateRows:
        """One of each row the fit reads; the typed rows they decode to."""
        red = self.observe(_RED)
        scanned = self.observe(_RED)
        passed = self.observe(_PASS)
        self.state.clear('r1', 'tip-1')
        self.state.note_outcome('r1', landed=True)
        self.state.note_blocked('r2')
        self.state.verify_alone(['r3', 'r4'], red_set=red, reason=AloneReason.UNSCANNABLE, scanning=True)
        self.scan(scanned, trees=20, secs=30.0)
        return RateRows(
            outcomes=(
                OutcomeRow(Kind.NEW, defective=False), OutcomeRow(Kind.NEW, defective=False),
                OutcomeRow(Kind.NEW, defective=True),
            ),
            fallbacks=(FallbackRow(red, scanning=True),),
            scans=(ScanRow(scanned, fell_back=False, tree_secs=(30.0,) * 20),),
            observations=(
                ObservationRow(red, Evidence.RED, 60.0), ObservationRow(scanned, Evidence.RED, 60.0),
                ObservationRow(passed, Evidence.PASS, 1800.0),
            ),
        )

    def landed(self, count: int, prefix: str = 'l') -> None:
        _landed(self.state, count, prefix)

    def blocked(self, count: int) -> None:
        _blocked(self.state, count)


class _FailingStore:
    """The events db, whose reads raise while ``failing`` is set."""

    def __init__(self, store: EventStore) -> None:
        self.store = store
        self.failing = False

    def fetch_recent_events_by_type(self, event_type: EventType, *, limit: int) -> list[dict]:
        if self.failing:
            raise sqlite3.OperationalError('disk I/O error')
        return self.store.fetch_recent_events_by_type(event_type, limit=limit)

    def fetch_events_after(self, event_types: Collection[EventType], after_id: int, limit: int) -> list[dict]:
        if self.failing:
            raise sqlite3.OperationalError('disk I/O error')
        return self.store.fetch_events_after(event_types, after_id, limit)


def _undecodable_warnings(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        r for r in caplog.records
        if r.name == 'orchestrator.merge_lane' and r.levelno == logging.WARNING
        and 'could not be decoded' in r.getMessage()
    ]


@pytest.mark.medium
class TestRateWindow:
    def test_rows_written_before_the_window_count_after_its_first_refresh(self, tmp_path: Path) -> None:
        rows = _Rows(tmp_path)
        expected = rows.a_mix()
        window = RateWindow(store=rows.store, settings=_SETTINGS)
        assert window.rates == start_rates(_SETTINGS)
        window.refresh()
        assert window.rates == lane_rates(expected, _SETTINGS)
        assert window.rates.n == RateCounts(defect_rate=3, cleared_defect_rate=0, unscannable_share=2, scan_tree_cost=20)
        assert window.rates.scan_tree_cost == pytest.approx(30 / 1800)

    def test_rows_written_after_a_refresh_count_after_the_next(self, tmp_path: Path) -> None:
        rows = _Rows(tmp_path)
        rows.a_mix()
        window = RateWindow(store=rows.store, settings=_SETTINGS)
        window.refresh()
        before = window.rates
        rows.blocked(2)
        rows.landed(3)
        assert window.rates == before
        window.refresh()
        assert window.rates.n.defect_rate == 3 + 5
        assert window.rates.defect_rate == pytest.approx((1 + 2 + _W * 0.14) / (8 + _W))

    def test_an_undecodable_row_is_skipped_and_the_rest_count(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        rows = _Rows(tmp_path)
        rows.landed(2)
        rows.store.emit_checked(EventType.merge_batch_state, data={'change': 'landed', 'request_id': 'x'})
        rows.store.emit_checked(EventType.merge_scan, data={'observation_id': 'o', 'outcome': 'eaten'})
        window = RateWindow(store=rows.store, settings=_SETTINGS)
        with caplog.at_level(logging.WARNING):
            window.refresh()
        assert window.rates.n.defect_rate == 2
        assert len(_undecodable_warnings(caplog)) == 1
        caplog.clear()
        rows.store.emit_checked(EventType.merge_observation, data={'observation_id': 'o', 'facts': {}})
        rows.landed(1, prefix='later')
        with caplog.at_level(logging.WARNING):
            window.refresh()
        assert window.rates.n.defect_rate == 3
        assert len(_undecodable_warnings(caplog)) == 1

    def test_a_scan_row_whose_tree_seconds_are_not_finite_is_skipped(self, tmp_path: Path) -> None:
        rows = _Rows(tmp_path)
        rows.a_mix()
        rows.scan('nan-scan', trees=20, secs=math.nan)
        assert len(rows.store.fetch_recent_events_by_type(EventType.merge_scan, limit=10)) == 2
        window = RateWindow(store=rows.store, settings=_SETTINGS)
        window.refresh()
        assert window.rates.n.scan_tree_cost == 20
        assert window.rates.scan_tree_cost == pytest.approx(30 / 1800)

    def test_the_window_holds_the_newest_outcomes(self) -> None:
        store = _MemoryEvents()
        _landed(_batch_state(store), OUTCOME_ROWS + 10)
        window = RateWindow(store=store, settings=_SETTINGS)
        window.refresh()
        assert window.rates.n.defect_rate == 600

    def test_a_raising_read_keeps_the_window(self, tmp_path: Path) -> None:
        rows = _Rows(tmp_path)
        rows.a_mix()
        store = _FailingStore(rows.store)
        window = RateWindow(store=store, settings=_SETTINGS)
        window.refresh()
        before = window.rates
        rows.blocked(4)
        store.failing = True
        window.refresh()
        assert window.rates == before
        store.failing = False
        window.refresh()
        assert window.rates.n.defect_rate == 3 + 4

    def test_a_raising_seed_leaves_the_start_and_seeds_on_the_next_refresh(self, tmp_path: Path) -> None:
        rows = _Rows(tmp_path)
        rows.a_mix()
        store = _FailingStore(rows.store)
        store.failing = True
        window = RateWindow(store=store, settings=_SETTINGS)
        window.refresh()
        assert window.rates == start_rates(_SETTINGS)
        store.failing = False
        window.refresh()
        assert window.rates.n.defect_rate == 3

    def test_more_rows_than_one_read_reseeds_from_the_newest(self) -> None:
        store = _MemoryEvents()
        state = _batch_state(store)
        window = RateWindow(store=store, settings=_SETTINGS)
        window.refresh()
        _blocked(state, REFRESH_LIMIT - OUTCOME_ROWS + 100)
        _landed(state, OUTCOME_ROWS)
        window.refresh()
        assert window.rates.n.defect_rate == OUTCOME_ROWS
        assert window.rates.defect_rate == pytest.approx((0 + _W * 0.14) / (OUTCOME_ROWS + _W))

    def test_no_store_leaves_the_start(self) -> None:
        window = RateWindow(store=None, settings=_SETTINGS)
        window.refresh()
        assert window.rates == start_rates(_SETTINGS)

    def test_the_rates_read_the_live_settings(self, tmp_path: Path) -> None:
        rows = _Rows(tmp_path)
        rows.a_mix()
        settings = MergeEvidenceConfig()
        window = RateWindow(store=rows.store, settings=settings)
        window.refresh()
        settings.fit_rates = False
        assert window.rates == start_rates(settings)
