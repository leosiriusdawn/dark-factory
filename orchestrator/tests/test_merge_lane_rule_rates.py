"""The batch rule's rates, fitted to the lane's rows (plans/merge-pool-batches-prd.md 6.5, row 46)."""
from __future__ import annotations

import pytest
from shared.merge_evidence import Evidence

from orchestrator.merge_evidence_config import MergeEvidenceConfig
from orchestrator.merge_lane.batch_rule import Kind, RateCounts, Rates
from orchestrator.merge_lane.rule_rates import (
    FALLBACK_ROWS,
    OBSERVATION_ROWS,
    OUTCOME_ROWS,
    SCAN_ROWS,
    FallbackRow,
    ObservationRow,
    OutcomeRow,
    RateRows,
    ScanRow,
    fit_rates,
    lane_rates,
    start_rates,
)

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
