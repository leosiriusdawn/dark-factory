"""The harness tallies a cap-skipped review checkpoint as a skip, never as a run.

The two harness review call sites are invoked directly on a bare ``Harness``:
``Harness.run()`` is never driven in this suite, and per-tick methods are
exercised by calling them (see test_harness_service_restart.py). A focused
review starts from a merge landing, so it is reached through
``_note_merge_all``, the merge worker's ``on_merge_landed`` callback.
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from typing import cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from _review_reports import review_report

from orchestrator.config import DeliveredChecksConfig, OrchestratorConfig
from orchestrator.harness import Harness
from orchestrator.review_cadence import ReviewMode
from orchestrator.review_checkpoint import ReviewCheckpoint, ReviewOutcome, ReviewReport
from orchestrator.reviewer_failure import ReviewerFailure, ReviewerFailureKind


def _harness_with_review(tmp_path: Path, review: ReviewReport) -> Harness:
    harness = Harness(OrchestratorConfig(
        project_root=tmp_path, delivered_checks=DeliveredChecksConfig(enabled=False),
    ))
    harness.git_ops.get_merge_diff_files = AsyncMock(return_value=([], None))
    stand_in = MagicMock(spec_set=ReviewCheckpoint)
    stand_in.due_review.return_value = ReviewMode.FOCUSED
    stand_in.run_focused = AsyncMock(return_value=review)
    stand_in.run_full = AsyncMock(return_value=review)
    harness.review_checkpoint = cast(ReviewCheckpoint, stand_in)
    return harness


async def _land_a_merge_that_makes_a_focused_review_due(harness: Harness) -> None:
    await harness._note_merge_all('1', 'base-sha', 'head-sha')
    reviews = [task for task in asyncio.all_tasks() if task.get_name() == 'review-checkpoint']
    assert len(reviews) == 1
    await reviews[0]


def _assert_skip_warned(caplog: pytest.LogCaptureFixture, review_id: str) -> None:
    assert any(
        record.levelno == logging.WARNING
        and review_id in record.getMessage()
        and ReviewOutcome.SKIPPED_CAPPED.value in record.getMessage()
        for record in caplog.records
    ), [record.getMessage() for record in caplog.records]


@pytest.mark.asyncio
class TestReviewCallSitesRecordOutcome:
    async def test_skipped_focused_checkpoint_is_not_counted_as_a_run(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        harness = _harness_with_review(
            tmp_path, review_report(ReviewOutcome.SKIPPED_CAPPED, review_id='r-focused'),
        )
        caplog.set_level(logging.WARNING, logger='orchestrator.harness')

        await _land_a_merge_that_makes_a_focused_review_due(harness)

        assert harness.report.review_checkpoints == 0
        assert harness.report.review_checkpoints_skipped == 1
        _assert_skip_warned(caplog, 'r-focused')

    async def test_skipped_full_review_is_not_counted_as_a_run(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        harness = _harness_with_review(
            tmp_path, review_report(ReviewOutcome.SKIPPED_CAPPED, review_id='r-full'),
        )
        caplog.set_level(logging.WARNING, logger='orchestrator.harness')

        await harness._run_full_review_and_tag()

        assert harness.report.review_checkpoints == 0
        assert harness.report.review_checkpoints_skipped == 1
        _assert_skip_warned(caplog, 'r-full')

    async def test_focused_checkpoint_that_ran_is_counted(self, tmp_path: Path) -> None:
        harness = _harness_with_review(tmp_path, review_report(ReviewOutcome.RAN))

        await _land_a_merge_that_makes_a_focused_review_due(harness)

        assert harness.report.review_checkpoints == 1

    async def test_a_review_that_ran_without_a_verdict_is_counted_and_says_why(
        self, tmp_path: Path, caplog: pytest.LogCaptureFixture,
    ) -> None:
        cut_off = ReviewerFailure(ReviewerFailureKind.TURN_CAP, 'hit max_turns (turns=180)')
        harness = _harness_with_review(
            tmp_path, review_report(ReviewOutcome.RAN, review_id='r-cut-off', reviewer_failure=cut_off),
        )
        caplog.set_level(logging.WARNING, logger='orchestrator.harness')

        await _land_a_merge_that_makes_a_focused_review_due(harness)

        assert harness.report.review_checkpoints == 1
        assert any(
            record.levelno == logging.WARNING
            and 'r-cut-off' in record.getMessage()
            and cut_off.describe() in record.getMessage()
            for record in caplog.records
        ), [record.getMessage() for record in caplog.records]
