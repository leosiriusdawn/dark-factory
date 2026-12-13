"""The run's result records: ``HarnessReport`` through its public surface, and the leaf's layering."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from _import_probe import orchestrator_modules_loaded_by
from _review_reports import review_report

from orchestrator.review_checkpoint import ReviewOutcome
from orchestrator.run_reports import HarnessReport

pytestmark = pytest.mark.medium


def _review_line(report: HarnessReport) -> str:
    return next(line for line in report.summary().splitlines() if 'Review checkpoints' in line)


class TestHarnessReportRecordsReviewOutcome:
    def test_a_review_that_ran_is_tallied_as_a_checkpoint(self) -> None:
        report = HarnessReport()

        report.record_review(review_report(
            ReviewOutcome.RAN, findings_count=3, tasks_created=('t1',), cost_usd=1.5,
        ))

        assert report.review_checkpoints == 1
        assert report.review_findings == 3
        assert report.review_tasks_created == 1
        assert report.review_cost_usd == 1.5
        assert report.review_checkpoints_skipped == 0

    def test_a_skipped_review_is_tallied_as_a_skip_only(self) -> None:
        report = HarnessReport()

        report.record_review(review_report(ReviewOutcome.SKIPPED_CAPPED))

        assert report.review_checkpoints == 0
        assert report.review_checkpoints_skipped == 1
        assert report.review_findings == 0
        assert report.review_tasks_created == 0
        assert report.review_cost_usd == 0.0
        assert report.reviews_attempted == 1

    def test_summary_reports_skips_when_no_review_ran(self) -> None:
        report = HarnessReport()
        report.record_review(review_report(ReviewOutcome.SKIPPED_CAPPED))

        line = _review_line(report)

        assert re.search(r'\b0\s+ran\b', line)
        assert re.search(r'\b1\s+skipped\b', line)

    def test_to_dict_carries_the_skipped_count_beside_the_existing_keys(self) -> None:
        report = HarnessReport()
        report.record_review(review_report(ReviewOutcome.SKIPPED_CAPPED))

        data = report.to_dict()

        assert data['review_checkpoints'] == 0
        assert data['review_checkpoints_skipped'] == 1
        for key in (
            'started_at', 'completed_at', 'total_tasks', 'completed', 'blocked',
            'escalated', 'total_cost_usd', 'paused_for_cap', 'cap_pause_duration_secs',
            'review_findings', 'review_tasks_created', 'review_cost_usd', 'task_reports',
        ):
            assert key in data


def test_importing_run_reports_loads_neither_harness_nor_run_store(tmp_path: Path) -> None:
    loaded = orchestrator_modules_loaded_by('orchestrator.run_reports', tmp_path)

    assert 'orchestrator.harness' not in loaded
    assert 'orchestrator.run_store' not in loaded


def test_importing_run_store_does_not_load_harness(tmp_path: Path) -> None:
    assert 'orchestrator.harness' not in orchestrator_modules_loaded_by('orchestrator.run_store', tmp_path)
